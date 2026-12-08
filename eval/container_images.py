"""Record image IDs from explicit live containers without inspecting image objects."""
import argparse
import json
import pathlib
import subprocess


def collect(container_ids, services, run=subprocess.check_output):
    if len(container_ids) != len(services) or len(set(container_ids)) != len(container_ids):
        raise ValueError("Expected exactly one running container per selected service")
    raw = run(["docker", "inspect", "--type", "container", *container_ids],
              encoding="utf-8", timeout=30)
    records = json.loads(raw)
    images, seen, projects = {}, set(), set()
    for record in records:
        labels = record.get("Config", {}).get("Labels", {})
        service = labels.get("com.docker.compose.service")
        project = labels.get("com.docker.compose.project")
        image = record.get("Image")
        if (service not in services or service in seen or not project or
                not record.get("State", {}).get("Running") or not isinstance(image, str) or not image):
            raise ValueError("Container identity/state does not match the running evaluation cluster")
        seen.add(service)
        projects.add(project)
        images[service] = image
    if seen != set(services) or len(projects) != 1:
        raise ValueError("Incomplete cluster or containers from different Compose projects")
    return images


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=pathlib.Path, required=True)
    parser.add_argument("--services", required=True, help="comma-separated running services")
    parser.add_argument("containers", nargs="+")
    args = parser.parse_args()
    images = collect(args.containers, args.services.split(","))
    args.out.write_text("\n".join(sorted(set(images.values()))) + "\n", encoding="utf-8")
    args.out.with_suffix(".json").write_text(json.dumps(images, indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()
