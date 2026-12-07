"""Rebuild the failover Markdown section from saved measurements, without Docker."""
import csv
import pathlib
import statistics
import sys

MARKER = "## Leader failover time (range 1)"


def update_summary(directory):
    directory = pathlib.Path(directory)
    with (directory / "failover.csv").open(encoding="utf-8", newline="") as stream:
        rows = list(csv.DictReader(stream))
    lines = [MARKER, "",
             "| Fault | Trials | Fault to new leader, mean (min-max) ms | Fault to first write, mean (min-max) ms |",
             "|---|---:|---:|---:|"]
    for fault in ("crash", "isolate"):
        selected = [row for row in rows if row["fault"] == fault]
        if not selected:
            continue
        leader = [int(row["fault_to_leader_ms"]) for row in selected]
        write = [int(row["fault_to_first_write_ms"]) for row in selected]
        lines.append(f"| leader {fault} | {len(selected)} | "
                     f"{statistics.mean(leader):.0f} ({min(leader)}-{max(leader)}) | "
                     f"{statistics.mean(write):.0f} ({min(write)}-{max(write)}) |")
    path = directory / "summary.md"
    original = path.read_text(encoding="utf-8") if path.exists() else ""
    # A previous interrupted report may already have appended the heading.
    prefix = original.split(MARKER, 1)[0].rstrip()
    path.write_text(prefix + ("\n\n" if prefix else "") + "\n".join(lines) + "\n", encoding="utf-8")


if __name__ == "__main__":
    update_summary(sys.argv[1])
