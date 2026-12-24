import os

import frappe
from frappe.tests.utils import FrappeTestCase


class TestCredAppend(FrappeTestCase):
	"""cred_append reads the attached CRED sales CSV into the preview table."""

	FILE = "cred_append_test_sales.csv"

	def setUp(self):
		self.path = frappe.get_site_path("public", "files", self.FILE)
		with open(self.path, "w") as f:
			f.write("Seller GST Num,Order Date,EE Invoice No,Order Status,Product Name\n")
			f.write("TESTGSTIN0001,01-01-2026,EE-INV-0001,Delivered,Sample Product\n")

	def tearDown(self):
		if os.path.exists(self.path):
			os.remove(self.path)
		frappe.db.rollback()

	def test_csv_attachment_fills_the_preview(self):
		doc = frappe.new_doc("Ecommerce Bill Import")
		doc.cred_attach = f"/files/{self.FILE}"
		doc.cred_append()
		self.assertEqual(len(doc.cred), 1)
		self.assertEqual(doc.cred[0].get("order_item_id"), "EE-INV-0001")
