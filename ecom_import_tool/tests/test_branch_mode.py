"""Branch on imported documents in Location and Cost Center branch mode.

Made-up data. Cost Center mode needs Business Needed Solutions; those tests
skip without it.

    bench --site <site> run-tests --app ecom_import_tool \
        --module ecom_import_tool.tests.test_branch_mode
"""

from unittest.mock import patch

import frappe
from frappe.tests.utils import FrappeTestCase

from ecom_import_tool.ecom_import_tool.utils import branch

WH_1 = "Stores - _TIRC"
WH_2 = "Finished Goods - _TIRC"


def _mapping(**kw):
	return frappe._dict(
		ecommerce_warehouse_mapping=[
			frappe._dict(erp_warehouse=WH_1, location="Loc One", cost_center=kw.get("row_cc")),
		],
		default_company_warehouse=WH_2,
		default_company_location="Loc Two",
		default_company_cost_center=kw.get("default_cc"),
	)


class FakeBranchApi:
	def __init__(self, mode, warehouse_branch=None):
		self.mode = mode
		self.warehouse_branch = warehouse_branch or {}

	def is_cost_center_mode(self):
		return self.mode == "Cost Center"

	def get_branch_for_warehouse(self, warehouse):
		return self.warehouse_branch.get(warehouse)


class TestBranchMode(FrappeTestCase):
	def tearDown(self):
		frappe.db.rollback()

	def _doc(self, **kw):
		return frappe._dict(location=None, cost_center="Default CC", **kw)

	def test_location_mode_writes_only_location(self):
		doc = self._doc()
		with patch.object(branch, "_branch_api", return_value=FakeBranchApi("Location", {WH_1: "WH CC"})):
			branch.set_location(doc, "Loc One", _mapping(row_cc="Row CC"), WH_1)
		self.assertEqual(doc.location, "Loc One")
		self.assertEqual(doc.cost_center, "Default CC")

	def test_without_bns_writes_only_location(self):
		doc = self._doc()
		with patch.object(branch, "_branch_api", return_value=None):
			branch.set_location(doc, "Loc One", _mapping(row_cc="Row CC"), WH_1)
		self.assertEqual((doc.location, doc.cost_center), ("Loc One", "Default CC"))

	def test_row_cost_center_first(self):
		doc = self._doc()
		api = FakeBranchApi("Cost Center", {WH_1: "WH CC"})
		with patch.object(branch, "_branch_api", return_value=api):
			branch.set_location(doc, "Loc One", _mapping(row_cc="Row CC"), WH_1)
		self.assertEqual((doc.location, doc.cost_center), ("Loc One", "Row CC"))

	def test_default_cost_center_for_default_warehouse(self):
		doc = self._doc()
		api = FakeBranchApi("Cost Center", {WH_2: "WH CC"})
		with patch.object(branch, "_branch_api", return_value=api):
			branch.set_location(doc, "Loc Two", _mapping(default_cc="Default Branch"), WH_2)
		self.assertEqual(doc.cost_center, "Default Branch")

	def test_warehouse_branch_when_mapping_blank(self):
		doc = self._doc()
		api = FakeBranchApi("Cost Center", {WH_1: "WH CC"})
		with patch.object(branch, "_branch_api", return_value=api):
			branch.set_location(doc, "Loc One", _mapping(), WH_1)
		self.assertEqual(doc.cost_center, "WH CC")

	def test_nothing_found_leaves_cost_center_for_lbs(self):
		doc = self._doc()
		with patch.object(branch, "_branch_api", return_value=FakeBranchApi("Cost Center")):
			branch.set_location(doc, "Loc One", _mapping(), WH_1)
		self.assertEqual((doc.location, doc.cost_center), ("Loc One", "Default CC"))

	def test_return_copies_branch_in_cost_center_mode(self):
		parent = frappe._dict(location="Loc One", cost_center="Row CC")
		cn = self._doc()
		with patch.object(branch, "_branch_api", return_value=FakeBranchApi("Cost Center")):
			branch.copy_branch(cn, parent)
		self.assertEqual((cn.location, cn.cost_center), ("Loc One", "Row CC"))
		cn = self._doc()
		with patch.object(branch, "_branch_api", return_value=FakeBranchApi("Location")):
			branch.copy_branch(cn, parent)
		self.assertEqual((cn.location, cn.cost_center), ("Loc One", "Default CC"))

	def test_real_bns_helper(self):
		if "business_needed_solutions" not in frappe.get_installed_apps():
			self.skipTest("Business Needed Solutions not installed")
		from business_needed_solutions.bns_branch_accounting import branch as bns_branch

		cc = frappe.get_cached_value("Company", "_Test Indian Registered Company", "cost_center")
		frappe.db.set_value("Warehouse", WH_1, "cost_center", cc)
		frappe.db.set_single_value(bns_branch.SETTINGS, "branch_dimension", "Cost Center")
		bns_branch.clear_branch_cache()
		try:
			doc = self._doc()
			branch.set_location(doc, "Loc One", _mapping(), WH_1)
			self.assertEqual(doc.cost_center, cc)
		finally:
			frappe.db.rollback()
			bns_branch.clear_branch_cache()
