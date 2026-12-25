// server-control-endpoint lets the load generator run the server instance's named actions and exchange files with it.
package main

import (
	"io"
	"log"
	"net/http"
	"os"
	"os/exec"
	"regexp"
)

var safeName = regexp.MustCompile(`^[A-Za-z0-9._-]+$`)

func main() {
	dir := os.Args[1]
	http.HandleFunc("/do", func(responseWriter http.ResponseWriter, request *http.Request) {
		arguments := request.URL.Query()["a"]
		for _, argument := range arguments {
			if !safeName.MatchString(argument) {
				http.Error(responseWriter, "bad argument", 400)
				return
			}
		}
		out, err := exec.Command(dir+"/bin/benchmark", append([]string{"server"}, arguments...)...).CombinedOutput()
		if err != nil {
			responseWriter.WriteHeader(500)
			out = append(out, []byte("\n"+err.Error()+"\n")...)
		}
		responseWriter.Write(out)
	})
	http.HandleFunc("/file", func(responseWriter http.ResponseWriter, request *http.Request) {
		name := request.URL.Query().Get("name")
		if !safeName.MatchString(name) {
			http.Error(responseWriter, "bad name", 400)
			return
		}
		published := dir + "/pub/" + name
		partial := published + ".part"
		if request.Method == "PUT" {
			file, err := os.OpenFile(partial, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o755)
			if err == nil {
				if _, err = io.Copy(file, request.Body); err == nil {
					if err = file.Close(); err == nil {
						err = os.Rename(partial, published)
					}
				}
			}
			if err != nil {
				http.Error(responseWriter, err.Error(), 500)
			}
			return
		}
		http.ServeFile(responseWriter, request, published)
	})
	log.Fatal(http.ListenAndServe(":8000", nil))
}
