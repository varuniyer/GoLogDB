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
	http.HandleFunc("/do", func(w http.ResponseWriter, r *http.Request) {
		arguments := r.URL.Query()["a"]
		for _, a := range arguments {
			if !safeName.MatchString(a) {
				http.Error(w, "bad argument", 400)
				return
			}
		}
		out, err := exec.Command(dir+"/server.sh", arguments...).CombinedOutput()
		if err != nil {
			w.WriteHeader(500)
			out = append(out, []byte("\n"+err.Error()+"\n")...)
		}
		w.Write(out)
	})
	http.HandleFunc("/file", func(w http.ResponseWriter, r *http.Request) {
		name := r.URL.Query().Get("name")
		if !safeName.MatchString(name) {
			http.Error(w, "bad name", 400)
			return
		}
		published := dir + "/pub/" + name
		partial := published + ".part"
		if r.Method == "PUT" {
			f, err := os.OpenFile(partial, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o755)
			if err == nil {
				if _, err = io.Copy(f, r.Body); err == nil {
					if err = f.Close(); err == nil {
						err = os.Rename(partial, published)
					}
				}
			}
			if err != nil {
				http.Error(w, err.Error(), 500)
			}
			return
		}
		http.ServeFile(w, r, published)
	})
	log.Fatal(http.ListenAndServe(":8000", nil))
}
