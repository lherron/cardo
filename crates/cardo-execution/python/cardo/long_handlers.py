"""Per-call shell: host EOF ends the call even while its function is blocked."""
from cardo.handlers import main

if __name__ == "__main__":
    main(independent=True)
