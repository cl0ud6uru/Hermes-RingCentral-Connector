"""RingCentral text contracts; no account, credentials, gateway or network needed."""
import unittest
from ringcentral_connector.adapter import RingCentralAdapter


class TableRendering(unittest.TestCase):
    def setUp(self):
        self.adapter = RingCentralAdapter.__new__(RingCentralAdapter)
        self.render = self.adapter.format_message

    def test_settings(self):
        answer = ('Use **Site Manager**.\n\n| Setting | Value |\n|---|---|\n'
                  '| Protocol | **SFTP** |\n| **Port** | `22` |\n| Key file | Approved `.pem` only |'
                  '\n\n[Setup guide](https://example.com)')
        expected = ('Use **Site Manager**.\n\n• **Protocol:** **SFTP**\n• **Port:** `22`\n'
                    '• **Key file:** Approved `.pem` only\n\n[Setup guide](https://example.com)')
        self.assertEqual(self.render(answer), expected)
        self.assertEqual(self.render(expected), expected)

    def test_compare_keeps_headers_values_and_empty_cells(self):
        source = 'Host | State | Seen\n:--- | :---: | ---:\napp01 | Up | Now\napp02 | Up | —\napp03 | | Yesterday'
        self.assertEqual(self.render(source), '• **Host:** app01 · **State:** Up · **Seen:** Now\n'
                         '• **Host:** app02 · **State:** Up · **Seen:** —\n'
                         '• **Host:** app03 · **State:** — · **Seen:** Yesterday')
        self.assertEqual(self.render('Before|After\n-|:-\n4|4'), '• **Before:** 4 · **After:** 4')

    def test_escaped_pipes_inline_code_and_multiple_tables(self):
        source = '| Field | Value |\n|---|---|\n| Match | A\\|B |\n| Command | `one | two` |\n\nNext:\n\nKey | Value\n---|---\nCount | 0'
        self.assertEqual(self.render(source), '• **Match:** A|B\n• **Command:** `one | two`\n\nNext:\n\n• **Count:** 0')

    def test_no_change_to_literals_and_ambiguous_input(self):
        table = '| Field | Value |\n|---|---|\n| Port | 22 |'
        for text in ('Use x | y\n---\nNot a table', 'Get-Service | Select-Object Name',
                     '    | Field | Value |\n    |---|---|\n    | Port | 22 |',
                     '```md\n' + table + '\n```', '~~~~\n' + table + '\n~~~~',
                     '````\n```\n' + table + '\n```\n````', '```\n' + table,
                     '|Key|Value|\n|--|--|', '|a|b|\n|-|-|-|\n|1|2|3|', '|a|b|\n|-|-|\n|1|2|3|'):
            with self.subTest(text=text):
                self.assertEqual(self.render(text), text)
        self.assertEqual(self.render(table + '\nGet-Service | Select-Object Name'),
                         '• **Port:** 22\nGet-Service | Select-Object Name')

    def test_readable_at_exact_limit(self):
        prefix = '• **Port:** '
        value = 'x' * (self.adapter.MAX_MESSAGE_LENGTH - len(prefix))
        self.assertEqual(self.render('Setting|Value\n---|---\nPort|' + value), prefix + value)

    def test_compact_when_repeated_headers_would_exceed_limit(self):
        table = 'Host|Last checked|Missing patches\n---|---|---\n' + '\n'.join(f'SRV{n:03d}|Today|{n}' for n in range(130))
        for text in (table, 'z' * (self.adapter.MAX_MESSAGE_LENGTH - len(table) - 1) + '\n' + table):
            result = self.render(text)
            self.assertLessEqual(len(result), self.adapter.MAX_MESSAGE_LENGTH)
            self.assertNotIn('|', result)
            self.assertIn('Missing patches', result)
            self.assertEqual(result.count('Today'), 130)
            for n in range(130):
                self.assertIn(f'SRV{n:03d}', result)
            self.assertTrue(result.endswith('129'))


if __name__ == '__main__':
    unittest.main()
