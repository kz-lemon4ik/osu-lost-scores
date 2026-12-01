import pathlib
import sys
import tempfile
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).parent))
import third_party


class Libraries(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.root = pathlib.Path(self.folder.name)

    def tearDown(self):
        self.folder.cleanup()

    def package(self, name, licence, files=(), authors=(), source="registry"):
        home = self.root / name
        home.mkdir()
        for file, text in dict(files).items():
            (home / file).write_text(text, encoding="utf-8")
        return {
            "id": name,
            "name": name,
            "version": "1.0.0",
            "license": licence,
            "authors": list(authors),
            "repository": f"https://example.org/{name}",
            "source": source,
            "manifest_path": str(home / "Cargo.toml"),
        }

    def graph(self, packages, links):
        nodes = [
            {
                "id": package["id"],
                "deps": [
                    {"pkg": to, "dep_kinds": [{"kind": kind}]}
                    for to, kind in links.get(package["id"], [])
                ],
            }
            for package in packages
        ]
        return {"packages": packages, "resolve": {"nodes": nodes}}

    def test_only_what_ends_up_in_the_programs_is_listed(self):
        packages = [
            self.package("app", None, source=None),
            self.package("used", "MIT"),
            self.package("deeper", "MIT"),
            self.package("build-only", "MIT"),
            self.package("test-only", "MIT"),
        ]
        graph = self.graph(
            packages,
            {
                "app": [("used", None), ("build-only", "build"), ("test-only", "dev")],
                "used": [("deeper", None)],
            },
        )
        names = [package["name"] for package in third_party.libraries([graph], ["app"])]
        self.assertEqual(names, ["deeper", "used"])

    def test_a_library_of_one_platform_is_listed_once(self):
        app = self.package("app", None, source=None)
        shared = self.package("shared", "MIT")
        windows = self.package("windows-only", "MIT")
        graphs = [
            self.graph([app, shared], {"app": [("shared", None)]}),
            self.graph([app, shared, windows], {"app": [("shared", None), ("windows-only", None)]}),
        ]
        names = [package["name"] for package in third_party.libraries(graphs, ["app"])]
        self.assertEqual(names, ["shared", "windows-only"])

    def test_the_texts_of_the_library_are_taken_and_equal_texts_are_printed_once(self):
        packages = [
            self.package("one", "MIT", {"LICENSE-MIT": "MIT text\n", "NOTICE": "Made by one\n"}),
            self.package("two", "MIT", {"LICENSE": "MIT text\r\n"}),
        ]
        printed = third_party.document(packages)
        self.assertEqual(printed.count("MIT text"), 1)
        self.assertIn("one 1.0.0, two 1.0.0", printed)
        self.assertIn("Made by one", printed)
        self.assertIn("https://example.org/two", printed)

    def test_a_library_without_a_text_gets_the_text_of_its_licence(self):
        packages = [
            self.package("bare", "MIT OR Apache-2.0", authors=["Ann <ann@example.org>"]),
            self.package("apache", "Apache-2.0", {"LICENSE-APACHE": "Apache License\nVersion 2.0\n"}),
            self.package("plain-apache", "Apache-2.0"),
        ]
        printed = third_party.document(packages)
        self.assertIn("Copyright (c) Ann", printed)
        self.assertNotIn("ann@example.org", printed)
        self.assertEqual(printed.count("Version 2.0"), 1)
        self.assertIn("apache 1.0.0, plain-apache 1.0.0", printed)

    def test_of_a_folder_of_licences_only_the_open_ones_it_names_are_taken(self):
        slint = self.package("window", "GPL-3.0-only OR LicenseRef-Paid-1.0")
        folder = self.root / "window" / "LICENSES"
        folder.mkdir()
        (folder / "GPL-3.0-only.txt").write_text("GPL text", encoding="utf-8")
        (folder / "LicenseRef-Paid-1.0.md").write_text("Paid text", encoding="utf-8")
        (folder / "CC-BY-ND-4.0.txt").write_text("Other text", encoding="utf-8")
        printed = third_party.document([slint])
        self.assertIn("GPL text", printed)
        self.assertNotIn("Paid text", printed)
        self.assertNotIn("Other text", printed)

    def test_a_library_that_names_no_licence_is_fine_when_it_carries_the_text(self):
        printed = third_party.document([self.package("quiet", None, {"LICENSE": "Quiet text"})])
        self.assertIn("quiet 1.0.0: its own text below", printed)
        self.assertIn("Quiet text", printed)

    def test_a_library_whose_licence_is_unknown_stops_the_release(self):
        for licence in [None, "", "Made-Up-1.0"]:
            package = self.package(f"odd-{licence}", licence)
            with self.assertRaises(third_party.Unlicensed):
                third_party.document([package])


if __name__ == "__main__":
    unittest.main()
