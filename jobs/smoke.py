"""Entry point of the `smoke` job. All logic lives in the installed package."""

from procurement.ops.smoke_checks import main

if __name__ == "__main__":
    main()
