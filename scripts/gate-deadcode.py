"""Report Go functions unreachable on every platform that builds them."""

import json
import os
from pathlib import Path
import subprocess
import sys


TEST_SUPPORT = {"mycelium/internal/" + name for name in ("scenario", "testenv", "testguard")}


def scan(tool, target):
    # Native Darwin includes libproc and the system service hooks. Linux
    # hosts can load the portable Darwin variant without a macOS SDK.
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

    # Test executables make shared fixtures reachable. Test declarations
    # and packages that exist for test support are outside this check.
    packages = json.loads(subprocess.check_output(
        [tool, "-test", "-generated", "-json", "./..."], env=env, text=True))
    dead = set()
    for package in packages or []:
        if package["Path"] in TEST_SUPPORT:
            continue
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
    darwin_files, darwin_dead = scan(tool, "darwin")
    linux_files, linux_dead = scan(tool, "linux")
    dead = darwin_dead & linux_dead
    dead.update(func for func in darwin_dead if func[0] not in linux_files)
    dead.update(func for func in linux_dead if func[0] not in darwin_files)
    for path, line, column, name in sorted(dead):
        print(f"{path.relative_to(Path.cwd())}:{line}:{column}: "
              f"unreachable func: {name} (delete it or wire it in)", file=sys.stderr)
    return bool(dead)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1]))
