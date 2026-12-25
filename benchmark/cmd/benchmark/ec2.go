package main

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// manageInstances creates, lists, and removes the EC2 resources of the benchmark. The aws command takes its
// credentials from the environment.
// benchmark ec2 sg | loadgen COMMIT | server COMMIT LOADGEN_IP TYPE NAME TAG PLAN STORE [REPLICA_IP] | ip ID | list | console ID | clean
func manageInstances(arguments []string) {
	required := func(name, meaning string) string {
		value := os.Getenv(name)
		if value == "" {
			fail("The variable " + name + ", which names " + meaning + ", is unset.")
		}
		return value
	}
	if err := os.Setenv("AWS_DEFAULT_REGION", environment("AWS_DEFAULT_REGION", "us-east-2")); err != nil {
		fail(err)
	}
	prefix := environment("PREFIX", "gologdb-ycsb2")
	state := environment("STATE", "instances")
	if err := os.MkdirAll(state, 0o755); err != nil {
		fail(err)
	}
	tags := func(resource, name string) string {
		return "ResourceType=" + resource + ",Tags=[{Key=Name,Value=" + prefix + "-" + name + "}]"
	}
	ec2 := func(arguments ...string) string {
		text, err := output("aws", append([]string{"ec2"}, arguments...)...)
		if err != nil {
			fail(err)
		}
		return text
	}
	show := func(arguments ...string) error { return run("aws", append([]string{"ec2"}, arguments...)...) }
	showOrExit := func(arguments ...string) {
		if show(arguments...) != nil {
			os.Exit(1)
		}
	}
	save := func(name, text string) {
		if err := os.WriteFile(state+"/"+name, []byte(text+"\n"), 0o644); err != nil {
			fail(err)
		}
	}
	prefixFilter := "Name=tag:Name,Values=" + prefix + "-*"

	requireArguments(arguments, 1)
	switch action := arguments[0]; action {
	case "sg":
		group := ec2("create-security-group", "--group-name", prefix, "--description", "gologdb benchmark, traffic inside the group alone", "--vpc-id", ec2("describe-vpcs", "--filters", "Name=is-default,Values=true", "--query", "Vpcs[0].VpcId", "--output", "text"),
			"--tag-specifications", tags("security-group", "sg"), "--query", "GroupId", "--output", "text")
		ec2("authorize-security-group-ingress", "--group-id", group, "--ip-permissions", "IpProtocol=-1,UserIdGroupPairs=[{GroupId="+group+"}]")
		save("sg.id", group)
		fmt.Println(group)
	case "loadgen", "server":
		var instanceType, name, size, commit string
		var startArguments []string
		if action == "loadgen" {
			requireArguments(arguments, 2)
			commit, instanceType, name, size = arguments[1], environment("LOADGEN_TYPE", "m9g.2xlarge"), "loadgen", "20"
			startArguments = []string{"loadgen"}
		} else {
			requireArguments(arguments, 8)
			commit, instanceType, name, size = arguments[1], arguments[3], arguments[4], "30"
			startArguments = append([]string{"server", arguments[2], name}, arguments[5:]...)
		}
		var userData strings.Builder
		userData.WriteString("#cloud-config\n")
		if action == "server" {
			userData.WriteString("growpart:\n  mode: \"off\"\nresize_rootfs: false\n")
		}
		// cloud-init runs each list as one command with quoted arguments. A failed command leaves the next to run.
		userData.WriteString("runcmd:\n")
		for _, line := range [][]string{
			// Each instance powers itself off, which bounds the cost of a run that nobody ends.
			{"shutdown", "-h", "+" + required("LIFETIME_MINUTES", "the minutes after which each instance powers off")},
			{"echo", "YB init"},
			{"dnf", "-y", "-q", "install", "git-core", "golang"},
			{"git", "clone", "-q", "https://github.com/varuniyer/GoLogDB", repositoryPath},
			{"git", "-C", repositoryPath, "checkout", "-q", commit},
			append([]string{"env", "HOME=/root", "GOTOOLCHAIN=auto", "go", "-C", repositoryPath + "/benchmark", "run", "./cmd/benchmark", "prepare-instance"}, startArguments...),
		} {
			quoted := make([]string, len(line))
			for i, argument := range line {
				quoted[i] = strconv.Quote(argument)
			}
			userData.WriteString("- [" + strings.Join(quoted, ", ") + "]\n")
		}
		userDataFile := state + "/userdata-" + name + ".yaml"
		if err := os.WriteFile(userDataFile, []byte(userData.String()), 0o644); err != nil {
			fail(err)
		}
		group, err := os.ReadFile(state + "/sg.id")
		if err != nil {
			fail(err)
		}
		// The default AMI is Fedora Cloud 45 for arm64 in us-east-2. One subnet holds every instance of a run, so the
		// stores see one network path.
		id := ec2("run-instances", "--image-id", environment("AMI", "ami-0995cb1f3be3dc6b0"), "--instance-type", instanceType, "--security-group-ids", strings.TrimSpace(string(group)),
			"--subnet-id", required("SUBNET", "the subnet of every instance"), "--user-data", "fileb://"+userDataFile, "--instance-initiated-shutdown-behavior", "terminate", "--metadata-options", "HttpTokens=required",
			"--block-device-mappings", "DeviceName=/dev/sda1,Ebs={VolumeSize="+size+",VolumeType=gp3,DeleteOnTermination=true}",
			"--tag-specifications", tags("instance", name), tags("volume", name), "--query", "Instances[0].InstanceId", "--output", "text")
		save(name+".id", fmt.Sprintf("%s %s %d", id, instanceType, time.Now().Unix()))
		fmt.Println(name, id)
	case "ip":
		requireArguments(arguments, 2)
		showOrExit("describe-instances", "--instance-ids", arguments[1], "--query", "Reservations[0].Instances[0].PrivateIpAddress", "--output", "text")
	case "list":
		showOrExit("describe-instances", "--filters", prefixFilter, "Name=instance-state-name,Values=pending,running,stopping,shutting-down,stopped",
			"--query", "Reservations[].Instances[].[InstanceId,InstanceType,State.Name,Tags[?Key==`Name`]|[0].Value]", "--output", "text")
	case "console":
		requireArguments(arguments, 2)
		showOrExit("get-console-output", "--latest", "--instance-id", arguments[1], "--query", "Output", "--output", "text")
	case "clean":
		ids := strings.Fields(ec2("describe-instances", "--filters", prefixFilter, "Name=instance-state-name,Values=pending,running,stopping,stopped",
			"--query", "Reservations[].Instances[].InstanceId", "--output", "text"))
		// A failure to end one resource leaves the removal of the others to run.
		if len(ids) > 0 && show(append(append([]string{"terminate-instances", "--instance-ids"}, ids...), "--query", "TerminatingInstances[].CurrentState.Name", "--output", "text")...) == nil {
			_ = show(append([]string{"wait", "instance-terminated", "--instance-ids"}, ids...)...)
		}
		for _, group := range strings.Fields(ec2("describe-security-groups", "--filters", prefixFilter, "--query", "SecurityGroups[].GroupId", "--output", "text")) {
			if show("delete-security-group", "--group-id", group) == nil {
				fmt.Println("The security group " + group + " is deleted.")
			}
		}
		showOrExit("describe-volumes", "--filters", prefixFilter, "--query", "Volumes[].[VolumeId,State]", "--output", "text")
	default:
		fmt.Println("This action is unknown.")
		os.Exit(1)
	}
}
