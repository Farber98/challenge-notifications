"""Register the devices the harness needs.

The service delivers to the devices registered for a recipient and never
invents a token, so a harness that submits events for users with no
registered device has nothing to deliver to. This registers one to three
devices for each user through POST /devices. Run it once before the harness,
or copy the shape into your own harness.

    python3 register_devices.py [--target http://localhost:8080] [--users 500]

The users are the ones the load harness names: user_0001 to user_0500, one
picked at random per event (load_harness/submit.py). The plan is the same every
run, so a number measured against it can be measured again.
"""

import argparse
import concurrent.futures
import json
import os
import sys
import urllib.error
import urllib.request

DEFAULT_TARGET = "http://localhost:8080"
PLATFORMS = ("ios", "android", "web")


def device_plan(users):
    """The devices of each user: one to three, cycling.

    The brief's shape. The cycle is fixed, so two runs of the same scenario
    hold the same work.
    """
    plan = []
    for index in range(users):
        user_id = f"user_{index + 1:04d}"
        tokens = [f"tok_{user_id}_{j}" for j in range(1 + index % 3)]
        plan.append((user_id, tokens))
    return plan


def register_device(target, user_id, token, platform):
    """Register one device. True when the service took it."""
    body = json.dumps({"user_id": user_id, "token": token,
                       "platform": platform}).encode()
    request = urllib.request.Request(
        target.rstrip("/") + "/devices", data=body, method="POST",
        headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(request, timeout=15) as response:
            response.read()
            return 200 <= response.status < 300
    except urllib.error.HTTPError:
        return False
    except (urllib.error.URLError, OSError):
        return False


def register_devices(target, plan):
    """Register the plan's devices. Returns (registered, failed)."""
    jobs = [(user_id, token, PLATFORMS[index % len(PLATFORMS)])
            for user_id, tokens in plan
            for index, token in enumerate(tokens)]

    def one(job):
        user_id, token, platform = job
        return register_device(target, user_id, token, platform)

    with concurrent.futures.ThreadPoolExecutor(max_workers=32) as pool:
        results = list(pool.map(one, jobs))
    registered = sum(1 for ok in results if ok)
    return registered, len(results) - registered


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target",
                        default=os.environ.get("SERVICE_URL", DEFAULT_TARGET),
                        help="the service base URL")
    parser.add_argument("--users", type=int, default=500)
    args = parser.parse_args()

    plan = device_plan(args.users)
    registered, failed = register_devices(args.target, plan)
    devices = sum(len(tokens) for _, tokens in plan)
    if failed:
        print(f"registered {registered} of {devices} devices for {len(plan)} users "
              f"({plan[0][0]} to {plan[-1][0]}) at {args.target}")
        print(f"{failed} registrations did not answer 2xx", file=sys.stderr)
        sys.exit(1)
    print(f"registered {devices} devices for {len(plan)} users "
          f"({plan[0][0]} to {plan[-1][0]}) at {args.target}")


if __name__ == "__main__":
    main()
