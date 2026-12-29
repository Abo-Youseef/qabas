import argparse
import sys


def main():
    parser = argparse.ArgumentParser(description="Local QABAS analytics")
    parser.add_argument(
        "command",
        choices=[
            "demo",
            "one",
            "run",
            "simulate-changes",
            "report",
            "large",
            "benchmark",
            "qabas",
        ],
    )
    command = parser.parse_args().command
    if command == "report":
        from .report import report

        report()
    elif command == "benchmark":
        from .benchmark import measure

        measure()
    else:
        from .pipeline import run

        sizes = {"one": "one", "demo": "small", "large": "large"}
        run(
            "qabas" if command == "qabas" else "demo",
            seed=sizes.get(command),
            simulate=command == "simulate-changes",
        )


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        # Never include SQL values, connection strings or source exceptions.
        print(
            f"Stage failed ({type(error).__name__}). Check configuration, run_log and local metrics. Retry the same command.",
            file=sys.stderr,
        )
        sys.exit(1)
