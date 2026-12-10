"""Report Go functions unreachable on every platform that builds them."""

import json
import os
from pathlib import Path
import subprocess
import sys


def build_files(target):
    # Darwin's runtime and probe import C and require a native macOS SDK.
    # Off Darwin, package metadata still identifies files shared with Linux.
    cgo = "1" if target == "darwin" and sys.platform == "darwin" else "0"
    env = dict(os.environ, GOOS=target, CGO_ENABLED=cgo)
    files = subprocess.check_output([
        "go", "list", "-f",
        '{{range .GoFiles}}{{$.Dir}}/{{.}}{{"\\n"}}{{end}}'
        '{{range .CgoFiles}}{{"cgo "}}{{$.Dir}}/{{.}}{{"\\n"}}{{end}}', "./...",
    ], env=env, text=True)
    cgo_files = {Path(file[4:]).resolve() for file in files.splitlines() if file.startswith("cgo ")}
    compiled = cgo_files | {Path(file).resolve() for file in files.splitlines()
                            if file and not file.startswith("cgo ")}
    return env, compiled, cgo_files


def scan(tool, target):
    env, compiled, cgo_files = build_files(target)
    # Test executables make shared fixtures reachable. Only declarations
    # from the build's non-test source files are reported.
    packages = json.loads(subprocess.check_output(
        [tool, "-test", "-generated", "-json", "./..."], env=env, text=True))
    dead = set()
    for package in packages or []:
        for func in package["Funcs"]:
            position = func["Position"]
            path = Path(position["File"]).resolve()
            if path not in compiled:
                continue
            line = position["Line"]
            name = func["Name"]
            # The Go call graph cannot see callers in C.
            if path in cgo_files and path.read_text().splitlines()[line - 2] == f"//export {name}":
                continue
            dead.add((path, line, position["Col"], name))
    return compiled, dead


def main(tool):
    linux_files, linux_dead = scan(tool, "linux")
    if sys.platform == "darwin":
        darwin_files, darwin_dead = scan(tool, "darwin")
        dead = darwin_dead & linux_dead
        dead.update(func for func in darwin_dead if func[0] not in linux_files)
    else:
        _, darwin_files, _ = build_files("darwin")
        dead = set()
        print("deadcode: checking Linux-only declarations; run on macOS for shared and Darwin declarations.")
    dead.update(func for func in linux_dead if func[0] not in darwin_files)
    for path, line, column, name in sorted(dead):
        print(f"{path.relative_to(Path.cwd())}:{line}:{column}: "
              f"unreachable func: {name} (delete it or wire it in)", file=sys.stderr)
    return bool(dead)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1]))
