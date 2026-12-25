#!/bin/bash
# ec2-instances.sh creates, lists, and removes the EC2 resources of the benchmark. It takes its AWS credentials from the environment.
# ec2-instances.sh sg | loadgen COMMIT | server COMMIT LOADGEN_IP TYPE NAME TAG PLAN STORE [REPLICA_IP] | list | console ID | clean
set -euo pipefail
# One subnet holds every instance of a run, so the stores see one network path.
: "${SUBNET:?SUBNET names the subnet of every instance.}"
# Each instance powers itself off after LIFETIME_MINUTES, which bounds the cost of a run that nobody ends.
: "${LIFETIME_MINUTES:?LIFETIME_MINUTES names the minutes after which each instance powers off.}"
export AWS_DEFAULT_REGION=${AWS_DEFAULT_REGION:-us-east-2}
AMI=${AMI:-ami-0995cb1f3be3dc6b0}
PREFIX=${PREFIX:-gologdb-ycsb2}
STATE=${STATE:-$PWD/instances}
mkdir -p $STATE

tags() { echo "ResourceType=$1,Tags=[{Key=Name,Value=$PREFIX-$2}]"; }


case ${1:-} in
sg)
	sg=$(aws ec2 create-security-group --group-name $PREFIX --description "gologdb benchmark, traffic inside the group alone" --vpc-id $(aws ec2 describe-vpcs --filters Name=is-default,Values=true --query 'Vpcs[0].VpcId' --output text) --tag-specifications "$(tags security-group sg)" --query GroupId --output text)
	aws ec2 authorize-security-group-ingress --group-id $sg --ip-permissions "IpProtocol=-1,UserIdGroupPairs=[{GroupId=$sg}]" > /dev/null
	echo $sg > $STATE/sg.id; echo $sg ;;
loadgen | server)
	role=$1 commit=$2
	if [ $role = loadgen ]; then type=${LOADGEN_TYPE:-m9g.2xlarge}; name=loadgen; args=loadgen; size=20; srv=0
	else type=$4 name=$5 args="server $3 $5 $6 $7 $8 ${9:-}"; size=30; srv=1; fi
	{
		echo '#cloud-config'
		[ $srv = 1 ] && printf 'growpart:\n  mode: "off"\nresize_rootfs: false\n'
		cat <<EOT
runcmd:
- |
  exec >> /var/log/bench-init.log 2>&1
  echo "YB init" > /dev/ttyS0
  shutdown -h +$LIFETIME_MINUTES
  dnf -y -q install git-core golang
  git clone -q https://github.com/varuniyer/GoLogDB /opt/gologdb
  git -C /opt/gologdb checkout -q $commit
  env HOME=/root GOTOOLCHAIN=auto go -C /opt/gologdb/benchmark run ./cmd/benchmark prepare-instance $args
EOT
	} > $STATE/userdata-$name.yaml
	id=$(aws ec2 run-instances --image-id $AMI --instance-type $type --security-group-ids $(cat $STATE/sg.id) \
		--subnet-id $SUBNET --user-data fileb://$STATE/userdata-$name.yaml --instance-initiated-shutdown-behavior terminate --metadata-options HttpTokens=required \
		--block-device-mappings "DeviceName=/dev/sda1,Ebs={VolumeSize=$size,VolumeType=gp3,DeleteOnTermination=true}" \
		--tag-specifications "$(tags instance $name)" "$(tags volume $name)" --query 'Instances[0].InstanceId' --output text)
	echo "$id $type $(date +%s)" > $STATE/$name.id
	echo "$name $id" ;;
ip) aws ec2 describe-instances --instance-ids $2 --query 'Reservations[0].Instances[0].PrivateIpAddress' --output text ;;
list) aws ec2 describe-instances --filters "Name=tag:Name,Values=$PREFIX-*" "Name=instance-state-name,Values=pending,running,stopping,shutting-down,stopped" --query 'Reservations[].Instances[].[InstanceId,InstanceType,State.Name,Tags[?Key==`Name`]|[0].Value]' --output text ;;
console) aws ec2 get-console-output --latest --instance-id $2 --query Output --output text ;;
clean)
	ids=$(aws ec2 describe-instances --filters "Name=tag:Name,Values=$PREFIX-*" "Name=instance-state-name,Values=pending,running,stopping,stopped" --query 'Reservations[].Instances[].InstanceId' --output text)
	[ -n "$ids" ] && aws ec2 terminate-instances --instance-ids $ids --query 'TerminatingInstances[].CurrentState.Name' --output text && aws ec2 wait instance-terminated --instance-ids $ids
	for sg in $(aws ec2 describe-security-groups --filters "Name=tag:Name,Values=$PREFIX-*" --query 'SecurityGroups[].GroupId' --output text); do aws ec2 delete-security-group --group-id $sg && echo "deleted $sg"; done
	aws ec2 describe-volumes --filters "Name=tag:Name,Values=$PREFIX-*" --query 'Volumes[].[VolumeId,State]' --output text ;;
*) echo "This action is unknown."; exit 1 ;;
esac
