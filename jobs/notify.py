"""Entry point of the `notify_on_failure` task. All logic lives in the installed package."""

from procurement.ops.notify import main

if __name__ == "__main__":
    main()
