import re
import sys


def recovery_time(lines):
    probes = []
    for line in lines:
        match = re.search(r"probe (\d+) (\d+) ([\d.]+)", line)
        if match:
            start, status, duration = match.groups()
            probes.append((int(start), int(status), float(duration)))
    probes.sort()
    for i in range(len(probes) - 9):
        group = probes[i : i + 10]
        if all(code == 200 and ms <= 400 for _, code, ms in group):
            return max(start + ms for start, _, ms in group) / 1000
    return None


if __name__ == "__main__":
    seconds = recovery_time(sys.stdin)
    print(f"{seconds:.2f} s" if seconds is not None else "No recovery observed")
