"""Entry point of the `reconcile` task. All logic lives in the installed package."""

from procurement.ops.reconcile import main

if __name__ == "__main__":
    main()
