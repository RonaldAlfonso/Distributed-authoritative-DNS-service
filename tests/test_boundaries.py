"""Rule P1 of the ADR: the core and the ports never depend on the runtime."""
import ast
import pathlib
import tempfile
import unittest

SRC = pathlib.Path(__file__).resolve().parents[1] / "src" / "p18"

FORBIDDEN = {
    "ray", "socket", "socketserver", "select", "selectors", "asyncio", "threading",
    "multiprocessing", "concurrent", "subprocess", "time", "random", "datetime", "secrets",
}
PURE_LAYERS = ("core", "ports")


def find_violations(package_root, layers=PURE_LAYERS):
    """Return one message per forbidden import found in the pure layers."""
    found = []
    for layer in layers:
        for path in sorted((package_root / layer).rglob("*.py")):
            tree = ast.parse(path.read_text(encoding="utf-8"))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    modules = [alias.name for alias in node.names]
                elif isinstance(node, ast.ImportFrom):
                    modules = [node.module or ""]
                    if node.level > 0 and "adapters" in (node.module or "").split("."):
                        found.append(f"{path.relative_to(package_root)}: imports adapters")
                else:
                    continue
                for module in modules:
                    parts = module.split(".")
                    if parts[0] in FORBIDDEN or (parts[0] == "p18" and "adapters" in parts):
                        found.append(f"{path.relative_to(package_root)}: imports {module}")
    return found


class BoundaryTest(unittest.TestCase):
    def test_pure_layers_have_no_runtime_imports(self):
        self.assertEqual(find_violations(SRC), [])

    def test_checker_detects_violations(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            (root / "core").mkdir()
            (root / "ports").mkdir()
            (root / "core" / "bad.py").write_text("import ray\nfrom socket import socket\nfrom ..adapters import x\n")
            (root / "ports" / "ok.py").write_text("import dataclasses\n")
            found = find_violations(root)
        self.assertEqual(len(found), 3)
        self.assertTrue(all(message.startswith("core/bad.py") for message in found))


if __name__ == "__main__":
    unittest.main()
