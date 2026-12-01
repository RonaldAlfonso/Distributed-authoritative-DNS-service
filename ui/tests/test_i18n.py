"""The two languages of the page: the catalogs say the same, and everything that the page, the HTML and the server ask for is in them."""
import ast
import json
import os
import re
import unittest
from html.parser import HTMLParser

from p18ui import commands, messages
from p18ui.group import FAILED, STARTING, STOPPED, STOPPING, UP
from p18ui.jobs import CANCELLED, FAILED as JOB_FAILED, OK, QUEUED, RUNNING, SKIPPED

STATIC = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "static")
APP = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "p18ui", "app.py")


def read(name):
    with open(os.path.join(STATIC, name), encoding="utf-8") as handle:
        return handle.read()


def catalogs():
    text = read("i18n.js")
    out = {}
    for marker in ("window.I18N =", "window.I18N_ERR ="):
        start = text.index("{", text.index(marker))
        out[marker] = json.JSONDecoder().raw_decode(text[start:])[0]
    return out["window.I18N ="], out["window.I18N_ERR ="]


CAT, ERR = catalogs()
EN, ES = CAT["en"], CAT["es"]
JS = read("app.js")
HTML = read("index.html")


class _Texts(HTMLParser):
    """The text inside every element that has a data-i18n, with the markup of its children taken out."""

    VOID = {"input", "br", "img", "meta", "link", "hr"}

    def __init__(self):
        super().__init__()
        self.stack, self.found = [], []

    def handle_starttag(self, tag, attrs):
        if tag in self.VOID:
            return
        key = dict(attrs).get("data-i18n")
        self.stack.append([tag, key, []])

    def handle_endtag(self, tag):
        if tag in self.VOID or not self.stack:
            return
        element = self.stack.pop()
        text = "".join(element[2])
        if element[1]:
            self.found.append((element[1], re.sub(r"\s+", " ", text).strip()))
        for parent in self.stack:
            parent[2].append(text)

    def handle_data(self, data):
        if self.stack:
            self.stack[-1][2].append(data)


def html_texts():
    parser = _Texts()
    parser.feed(HTML)
    return parser.found


def placeholders(text):
    return set(re.findall(r"\{(\w+)\}", text))


class CatalogTest(unittest.TestCase):
    def test_the_languages_are_english_and_spanish(self):
        self.assertEqual(sorted(CAT), ["en", "es"])

    def test_both_languages_have_the_same_keys(self):
        self.assertEqual(sorted(set(EN) - set(ES)), [], "in English and not in Spanish")
        self.assertEqual(sorted(set(ES) - set(EN)), [], "in Spanish and not in English")

    def test_no_text_is_empty_and_both_use_the_same_placeholders(self):
        for key in EN:
            self.assertTrue(EN[key].strip() and ES[key].strip(), key)
            self.assertEqual(placeholders(EN[key]), placeholders(ES[key]), key)

    def test_the_markup_of_a_text_is_balanced(self):
        for lang, table in CAT.items():
            for key, text in table.items():
                self.assertEqual(text.count("`") % 2, 0, "%s %s" % (lang, key))
                self.assertEqual(text.count("**") % 2, 0, "%s %s" % (lang, key))
                self.assertEqual(text.count("`") // 2, EN[key].count("`") // 2, "the code spans of %s differ" % key)

    def test_the_spanish_is_not_just_a_copy_of_the_english(self):
        same = [k for k in EN if EN[k] == ES[k]]
        self.assertLess(len(same), 25, same)  # names, codes and a few words are the same; the rest is translated


class UseTest(unittest.TestCase):
    def test_every_key_of_the_html_is_in_the_catalog(self):
        keys = set(re.findall(r'data-i18n="([\w.]+)"', HTML))
        for pair in re.findall(r'data-i18n-attr="([^"]+)"', HTML):
            keys.update(part.split(":")[1] for part in pair.split(";"))
        self.assertGreater(len(keys), 40)
        self.assertEqual(sorted(k for k in keys if k not in EN), [])

    def test_the_html_has_its_english_as_the_default_text(self):
        # the page reads in English until the script runs, and with no script at all
        texts = html_texts()
        self.assertGreater(len(texts), 40)
        for key, plain in texts:
            self.assertEqual(plain, re.sub(r"[`*]", "", EN[key]).strip(), key)

    def test_every_key_that_the_script_names_is_in_the_catalog(self):
        first = {k.split(".")[0] for k in EN}
        used = set()
        for found in re.findall(r"""['"]([a-z]+(?:\.[a-z0-9_]+)+)['"]""", JS):
            if found.split(".")[0] in first:
                used.add(found)
        self.assertGreater(len(used), 60)
        self.assertEqual(sorted(k for k in used if k not in EN), [])

    def test_the_words_that_the_server_sends_are_all_in_the_catalog(self):
        families = {
            "state": {STOPPED, STARTING, UP, STOPPING, FAILED},
            "js": {OK, JOB_FAILED, RUNNING, QUEUED, CANCELLED, SKIPPED},
            "res": {"accepted", "refused", "rejected"},
            "role": {"leader", "follower", "candidate"},
            "regime": {"starting", "fresh", "stale", "expired"},
            "fld": set(messages.FIELDS),
        }
        for prefix, values in families.items():
            for value in values:
                self.assertIn("%s.%s" % (prefix, value), EN, "%s.%s" % (prefix, value))

    def test_every_key_in_the_catalog_is_used_by_something(self):
        families = ("state.", "js.", "res.", "role.", "regime.", "fld.", "actor.", "err.")
        html = set(re.findall(r'data-i18n="([\w.]+)"', HTML))
        for pair in re.findall(r'data-i18n-attr="([^"]+)"', HTML):
            html.update(part.split(":")[1] for part in pair.split(";"))
        with open(APP, encoding="utf-8") as handle:
            server_keys = set(re.findall(r'\bL\("([\w.]+)"', handle.read()))
        unused = [k for k in EN if k not in html and k not in server_keys and not k.startswith(families) and "'%s'" % k not in JS and '"%s"' % k not in JS]
        self.assertEqual(unused, [])


class ServerMessagesTest(unittest.TestCase):
    def test_every_message_of_the_server_is_translated(self):
        self.assertEqual(sorted(set(messages.MESSAGES) - set(ERR["es"])), [])
        self.assertEqual(sorted(set(ERR["es"]) - set(messages.MESSAGES)), [], "a translation of a message that no longer exists")

    def test_the_translation_uses_the_parameters_of_the_message(self):
        for key, template in messages.MESSAGES.items():
            english = set(re.findall(r"%\((\w+)\)", template))
            self.assertEqual(placeholders(ERR["es"][key]), english, key)

    def test_the_fields_that_the_messages_name_are_translated(self):
        for field in messages.FIELDS:
            self.assertIn("fld." + field, ES)

    def test_every_message_that_the_code_raises_exists(self):
        raised = set()
        base = os.path.dirname(APP)
        for name in ("commands.py", "app.py"):
            with open(os.path.join(base, name), encoding="utf-8") as handle:
                tree = ast.parse(handle.read())
            for node in ast.walk(tree):
                if isinstance(node, ast.Call) and getattr(node.func, "id", None) in ("Invalid", "Conflict") and node.args and isinstance(node.args[0], ast.Constant):
                    raised.add(node.args[0].value)
                if isinstance(node, ast.Call) and getattr(node.func, "attr", None) == "_error" and len(node.args) > 1 and isinstance(node.args[1], ast.Constant):
                    raised.add(node.args[1].value)
        self.assertGreater(len(raised), 25)
        self.assertEqual(sorted(k for k in raised if k not in messages.MESSAGES), [])

    def test_a_message_renders_in_english_with_its_parameters(self):
        error = commands.Invalid("int_range", field="clients", low=1, high=64)
        self.assertEqual(str(error), "the number of clients must be from 1 to 64")
        self.assertEqual(error.payload, {"error": str(error), "key": "int_range", "params": {"field": "clients", "low": 1, "high": 64}})
        with self.assertRaises(KeyError):
            messages.Problem("no such key")


class LabelsOfTheServerTest(unittest.TestCase):
    def test_every_label_that_the_server_sends_has_both_texts_and_the_parameters_of_the_text(self):
        with open(APP, encoding="utf-8") as handle:
            tree = ast.parse(handle.read())
        found = {}
        for node in ast.walk(tree):
            if isinstance(node, ast.Call) and getattr(node.func, "id", None) == "L" and node.args:
                found.setdefault(node.args[0].value, set()).update(k.arg for k in node.keywords)
        self.assertGreater(len(found), 10)
        for key, given in found.items():
            self.assertIn(key, EN, key)
            self.assertEqual(placeholders(EN[key]), given, key)
            self.assertEqual(placeholders(ES[key]), given, key)


if __name__ == "__main__":
    unittest.main()
