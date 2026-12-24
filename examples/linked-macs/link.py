"""What this Mac can say about a cable to another computer. Reads only; changes nothing.

    python link.py          prints one JSON object
    python link.py FILE     the same, from a saved `system_profiler SPThunderboltDataType -json`

Two Macs are joined by a cable when each lists the other's domain. Both must say
so, which is how the queue tells a computer from a dock or a disk.
"""

import json
import re
import subprocess
import sys


def run(*command):
    try:
        return subprocess.run(command, capture_output=True, text=True, timeout=20).stdout
    except (OSError, subprocess.TimeoutExpired):
        return ""


def ports(profile):
    """Each Thunderbolt port: its own domain, the domain at the other end, and the speed agreed."""
    out = []
    for bus in profile.get("SPThunderboltDataType", []):
        tag = next((v for k, v in bus.items() if k.startswith("receptacle_") and isinstance(v, dict)), {})
        far = next((i for i in bus.get("_items") or [] if i.get("domain_uuid_key")), {})
        out.append({"port": tag.get("receptacle_id_key", ""), "domain": bus.get("domain_uuid_key", ""),
                    "other": far.get("domain_uuid_key", ""), "speed": tag.get("current_speed_key", "")})
    return out


def interfaces():
    """Port number to network interface, such as 1 to en2."""
    return dict(re.findall(r"Hardware Port: Thunderbolt (\d+)\nDevice: (\S+)", run("networksetup", "-listallhardwareports")))


def addresses(interface):
    return re.findall(r"inet (\S+)", run("ifconfig", interface))


def report(profile, live=True):
    links = [p for p in ports(profile) if p["other"]]
    if live:
        names = interfaces()
        bridged = set(re.findall(r"member: (\S+)", run("ifconfig", "bridge0")))
        for p in links:
            p["interface"] = names.get(p["port"], "")
            # macOS puts every Thunderbolt port into one bridge, and then the bridge has the address
            p["bridged"] = p["interface"] in bridged
            p["addresses"] = addresses("bridge0" if p["bridged"] else p["interface"]) if p["interface"] else []
    out = {"links": links, "free_ports": sum(not p["other"] for p in ports(profile))}
    if live:
        out["direct_memory"] = run("rdma_ctl", "status").strip() or "not on this macOS"
        out["macos"] = run("sw_vers", "-buildVersion").strip()
    return out


if __name__ == "__main__":
    if len(sys.argv) > 1:
        with open(sys.argv[1]) as f:
            print(json.dumps(report(json.load(f), live=False), indent=1))
    else:
        print(json.dumps(report(json.loads(run("system_profiler", "SPThunderboltDataType", "-json") or "{}")), indent=1))
