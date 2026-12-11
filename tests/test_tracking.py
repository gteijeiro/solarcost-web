import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from werkzeug.security import generate_password_hash

from sa_costs_web.app import aggregate_savings, create_app
from sa_costs_web.calculator import BridgeData
from sa_costs_web.config import WebConfig


class TrackingTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.config = WebConfig("http://primary", "localhost", 8890, Path(temp.name) / "web.db",
                                "test", "INFO", 1, "example-token")
        self.app = create_app(self.config)
        self.app.testing = True
        self.master = self.app.extensions["repo"]
        self.admin = self.master.create_user("owner", generate_password_hash("example"))
        self.client = self.app.test_client()
        self.login()

    def login(self, user="owner"):
        return self.client.post("/login", data={"username": user, "password": "example"}, follow_redirects=True)

    def add_site(self):
        self.client.post("/tracking/new", data={"name": "Taller", "bridge_url": "http://taller:8765/"})
        return self.master.list_tracking_accounts()[-1]["id"]

    def test_single_site_skips_picker_and_multiple_sites_require_choice_at_login(self):
        self.assertEqual(self.client.get("/").status_code, 200)
        second = self.add_site()
        self.client.post("/logout")
        page = self.login()
        self.assertEqual(page.request.path, "/tracking")
        self.assertIn("Taller", page.text)
        self.assertIn("/tracking", self.client.get("/periods").location)
        self.assertEqual(self.client.post("/tracking/99/select").status_code, 404)
        opened = self.client.post(f"/tracking/{second}/select", follow_redirects=True)
        self.assertEqual(opened.request.path, "/")
        self.assertIn("<strong>Taller</strong>", opened.text)

    def test_accounts_isolate_periods_exports_and_bridge_even_across_restarts(self):
        self.client.post("/periods/save", data={"name": "Casa mayo", "starts_on": "2026-05-01"})
        second = self.add_site()
        self.client.post(f"/tracking/{second}/select")
        self.client.post(f"/periods/save?tracking={second}", data={"name": "Taller mayo", "starts_on": "2026-05-01"})
        second_export = self.client.get("/settings/export").get_json()
        self.assertEqual([p["name"] for p in second_export["data"]["periods"]], ["Taller mayo"])
        # Reusing an old form with a matching local period id must not delete either record.
        self.client.post("/periods/1/delete?tracking=1")
        self.client.post("/periods/1/delete")
        with patch("sa_costs_web.app.fetch_bridge_data", return_value=BridgeData({}, [])) as bridge:
            self.assertIn("Taller mayo", self.client.get("/").text)
            bridge.assert_called_with("http://taller:8765", 1)
            api = self.client.get("/api/periods", headers={"Authorization": "Bearer example-token"})
            self.assertEqual([p["period_name"] for p in api.json["periods"]], ["Casa mayo"])
            bridge.assert_called_with("http://primary", 1)
        reopened = create_app(self.config).test_client()
        with reopened.session_transaction() as session:
            session.update(user_id=self.admin, tracking_id=second)
        self.assertEqual(reopened.get("/settings/export").json["data"], second_export["data"])

    def test_viewer_can_choose_but_not_edit_and_theme_is_personal(self):
        second = self.add_site()
        self.master.create_user("reader", generate_password_hash("example"), role="viewer", language="en")
        self.client.post("/logout")
        self.assertIn("Tracked accounts", self.login("reader").text)
        self.client.post(f"/tracking/{second}/select")
        self.client.post("/tracking/new", data={"name": "Otra", "bridge_url": "http://otro"})
        self.client.post(f"/tracking/{second}/edit", data={"name": "Cambio", "bridge_url": "http://otro"})
        self.assertEqual([r["name"] for r in self.master.list_tracking_accounts()], ["Principal", "Taller"])
        self.assertEqual(self.client.get("/settings/export").status_code, 302)
        dark = self.client.post("/account/theme", data={"theme": "dark"}, follow_redirects=True)
        self.assertIn('data-theme="dark"', dark.text)
        self.client.post("/logout")
        self.assertIn('data-theme="dark"', self.login("reader").text)
        self.client.post("/account/theme", data={"theme": "light"})
        self.assertIn('data-theme="light"', self.client.get("/account").text)
        self.assertEqual(self.master.get_user_by_id(self.admin)["theme"], "light")

    def test_invalid_bridge_and_duplicate_name_are_not_saved(self):
        for url in ("ftp://example", "http://[", "https://example:bad", "http://user@example"):
            self.client.post("/tracking/new", data={"name": "Segundo", "bridge_url": url})
        self.client.post("/tracking/new", data={"name": "principal", "bridge_url": "http://example"})
        self.assertEqual(len(self.master.list_tracking_accounts()), 1)

    def test_dashboard_filter_selects_by_id_and_does_not_filter_detail_table(self):
        for name, start in (("Abril", "2026-04-01"), ("Mayo", "2026-05-01")):
            self.client.post("/periods/save", data={"name": name, "starts_on": start})
        self.master.save_tariff_band(band_id=None, scope="default", billing_period_id=None,
                                     position=1, label="General", from_kwh=0, to_kwh=None, price_per_kwh=2)
        points = [{"iso": "2026-04-03T00:00:00-03:00", "grid_kwh": 10, "load_kwh": 40},
                  {"iso": "2026-05-03T00:00:00-03:00", "grid_kwh": 20, "load_kwh": 50}]
        with patch("sa_costs_web.app.fetch_bridge_data", return_value=BridgeData({}, points)):
            self.assertIn('data-billed="60.0" data-saved="120.0"', self.client.get("/").text)
            selected = self.client.get("/?filter=1&period=1").text
            self.assertIn('data-billed="20.0" data-saved="60.0"', selected)
            self.assertIn("Mayo</a>", selected)
            self.assertIn("Seleccioná al menos un período", self.client.get("/?filter=1").text)

    def test_credits_and_zero_are_not_discarded(self):
        summaries = [{"period": {"id": 1}, "total": 10, "load_variant": {"total": 6}},
                     {"period": {"id": 2}, "total": 0, "load_variant": {"total": 0}}]
        result = aggregate_savings(summaries, None)
        self.assertEqual((result["billed"], result["saved"], result["estimate"]), (10, -4, 6))
        self.assertEqual(aggregate_savings(summaries, {2})["ids"], {2})
