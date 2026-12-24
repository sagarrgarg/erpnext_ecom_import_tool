"""Branch for imported documents (Location or Cost Center branch mode).

Location mode (or Business Needed Solutions not installed): only the Location
is written, exactly as before. Cost Center mode: the Location is still written
(it mirrors the branch), and cost_center is set from, in order, the warehouse
mapping row's Cost Center, the mapping's Default Company Cost Center (for the
default warehouse), the warehouse's own branch. When none is set, Location
Based Series takes the branch from the Location's mirror Cost Center.
"""

import frappe


def _branch_api():
	if "business_needed_solutions" not in frappe.get_installed_apps():
		return None
	from business_needed_solutions.bns_branch_accounting import branch

	return branch


def is_cost_center_mode() -> bool:
	api = _branch_api()
	return bool(api and api.is_cost_center_mode())


def mapping_cost_center(mapping, warehouse=None, location=None):
	"""The Cost Center an Ecommerce Mapping gives this warehouse / location."""
	if mapping is None:
		return None
	for row in mapping.get("ecommerce_warehouse_mapping") or []:
		if row.get("cost_center") and row.erp_warehouse == warehouse and (not location or row.location == location):
			return row.cost_center
	if (
		mapping.get("default_company_cost_center")
		and warehouse == mapping.get("default_company_warehouse")
		and (not location or location == mapping.get("default_company_location"))
	):
		return mapping.default_company_cost_center
	return None


def set_location(doc, location, mapping=None, warehouse=None):
	"""doc.location = location, plus the branch Cost Center in Cost Center mode."""
	doc.location = location
	api = _branch_api()
	if not (api and api.is_cost_center_mode()):
		return
	cost_center = mapping_cost_center(mapping, warehouse, location) or api.get_branch_for_warehouse(warehouse)
	if cost_center:
		doc.cost_center = cost_center


def copy_branch(target, source):
	"""Return/credit note: take the original document's Location and branch."""
	target.location = source.location
	if is_cost_center_mode() and source.get("cost_center"):
		target.cost_center = source.cost_center
