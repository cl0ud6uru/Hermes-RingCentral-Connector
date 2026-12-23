"""Synthetic routing only; no profile credentials needed."""
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from ringcentral_connector.settings import read_settings, credential, CheckError
from scripts.save_token import save


class SettingsTests(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.home = Path(directory.name)
        self.config = self.home / "ringcentral.json"
        self.base = dict(bot_id="777", primary_user_id="301", primary_dm_id="401")

    def parse(self, **values):
        self.config.write_text(json.dumps({**self.base, **values}))
        return read_settings(self.home)

    def test_dm_only_is_default(self):
        cfg = self.parse()
        self.assertEqual(cfg.teams, {})
        self.assertIsNone(cfg.alert_team_id)

    def test_private_team_and_optional_alerts(self):
        cfg = self.parse(teams={"502": "Support Team"}, alert_team_id="502")
        self.assertEqual(cfg.teams[cfg.alert_team_id], "Support Team")

    def test_malformed_settings_never_enable_a_route(self):
        for change in [dict(bot_id="*"), dict(primary_user_id="777"), dict(bot_id=777),
                       dict(primary_dm_id="01"), dict(primary_user_id=" 301"),
                       dict(teams={"*": "All"}), dict(teams={"502": ""}), dict(teams=[]),
                       dict(teams={"401": "Not a team"}), dict(teams={"502": "X\nY"}),
                       dict(alert_team_id="502"), dict(teams={"502": "A"}, alert_team_id="501"),
                       dict(unknown_option="1")]:
            with self.subTest(change=change), self.assertRaises(CheckError):
                self.parse(**change)

    def test_missing_duplicate_and_invalid_json(self):
        with self.assertRaises(CheckError):
            read_settings(self.home)
        for text in ('{"bot_id": "1", "bot_id": "777", "primary_user_id":"301", "primary_dm_id":"401"}',
                     '[]', '"not an object"', '{}', '{'):
            self.config.write_text(text)
            with self.assertRaises(CheckError):
                read_settings(self.home)

    def test_token_is_local_exclusive_and_owner_only(self):
        save(self.home, "offline-test-only")
        with self.assertRaises(FileExistsError):
            save(self.home, "replacement")
        self.assertEqual(credential(self.home), "offline-test-only")
        path = self.home / ".ringcentral-token"
        path.chmod(0o644)
        with self.assertRaises(CheckError):
            credential(self.home)
        real = path.rename(self.home / "not-a-token")
        real.chmod(0o600)
        path.symlink_to(real)
        with self.assertRaises((CheckError, OSError)):
            credential(self.home)
