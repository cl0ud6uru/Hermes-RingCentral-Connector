"""Run by the human operator in a private Linux terminal, never in agent chat."""

import getpass
import os
from pathlib import Path
import sys
import warnings


def save(home, token):
    if (not token or not token.isascii() or not token.isprintable()
            or " " in token or len(token) >= 16384):
        raise ValueError("Expected only the installed bot access token.")
    target = home / ".ringcentral-token"
    fd = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "w", encoding="ascii") as output:
        os.fchmod(output.fileno(), 0o600)
        output.write(token + "\n")


def main():
    if len(sys.argv) != 2 or not sys.stdin.isatty():
        sys.exit("Run in a private terminal with only the Hermes profile directory as argument.")
    home = Path(sys.argv[1]).expanduser().resolve()
    if not (home / "config.yaml").is_file() or home.stat().st_uid != os.geteuid():
        sys.exit("Choose an existing Hermes profile directory owned by the current Linux user.")
    warnings.simplefilter("error", getpass.GetPassWarning)
    try:
        token = getpass.getpass("RingCentral bot access token (hidden): ").strip()
        save(home, token)
    except (EOFError, KeyboardInterrupt, getpass.GetPassWarning):
        sys.exit("Stopped. A private terminal with hidden input is required.")
    except FileExistsError:
        sys.exit("A token file already exists. No changes made.")
    except ValueError as exc:
        sys.exit(str(exc))
    except OSError:
        sys.exit("Could not save the credential. Check the profile directory permissions.")
    print("Saved the bot credential for the selected profile with mode 0600.")


if __name__ == "__main__":
    main()
