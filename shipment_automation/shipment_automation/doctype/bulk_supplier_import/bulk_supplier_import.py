import frappe
from frappe.model.document import Document
import openpyxl
from io import BytesIO
from shipment_automation.shipment_automation.utils import (
    clean_excel_val,
    map_excel_columns,
    get_excel_cell,
    normalize_country,
    normalize_gst_category,
    build_clean_address_fields,
    split_contact_values,
)


def clean_val(val):
    return clean_excel_val(val)


@frappe.whitelist()
def download_template():
    """Generates and downloads the Bulk Supplier Import Excel template."""
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "Bulk Supplier Import"

    headers = [
        "Supplier ID (Leave blank for Auto)", "Naming Series", "Supplier Name",
        "Supplier Type", "GST Category", "GSTIN",
        "Address Line 1", "Address Line 2", "Address Line 3", "Address Line 4",
        "City", "State", "Pincode", "Country",
        "Contact Person Name", "Email Address", "Mobile Number",
    ]
    ws.append(headers)

    from openpyxl.styles import Font
    for cell in ws[1]:
        cell.font = Font(bold=True)

    output = BytesIO()
    wb.save(output)
    output.seek(0)

    frappe.response["filename"] = "Bulk_Supplier_Import_Template.xlsx"
    frappe.response["filecontent"] = output.getvalue()
    frappe.response["type"] = "binary"


class BulkSupplierImport(Document):

    @frappe.whitelist()
    def start_validation(self):
        self.db_set("status", "Validating")
        self.db_set("validation_log", "⏳ Validation in progress. Please refresh in a few seconds.")
        frappe.db.commit()
        frappe.enqueue(
            "shipment_automation.shipment_automation.doctype.bulk_supplier_import.bulk_supplier_import.run_validation",
            queue="long", timeout=3600, docname=self.name,
        )
        return "Validation started. Refresh in a few seconds."

    @frappe.whitelist()
    def start_processing(self):
        if self.status != "Validated":
            frappe.throw("Please validate the data first.")
        self.db_set("status", "Processing")
        self.db_set("processing_log", "⏳ Creating Suppliers, Addresses & Contacts. Please refresh in a few seconds.")
        frappe.db.commit()
        frappe.enqueue(
            "shipment_automation.shipment_automation.doctype.bulk_supplier_import.bulk_supplier_import.run_processing",
            queue="long", timeout=3600, docname=self.name,
        )
        return "Processing started. Refresh in a few seconds."


def get_column_map(sheet):
    expected = {
        "id": ["Supplier ID (Leave blank for Auto)", "Supplier ID"],
        "series": ["Naming Series"],
        "name": ["Supplier Name"],
        "supp_type": ["Supplier Type", "Supplier Group"],
        "gst_cat": ["GST Category"],
        "gstin": ["GSTIN"],
        "addr1": ["Address Line 1", "Street Address"],
        "addr2": ["Address Line 2"],
        "addr3": ["Address Line 3"],
        "addr4": ["Address Line 4"],
        "city": ["City"],
        "state": ["State"],
        "pincode": ["Pincode"],
        "country": ["Country"],
        "contact_name": ["Contact Person Name"],
        "email": ["Email Address", "Email"],
        "mobile": ["Mobile Number", "Mobile", "Phone"],
    }
    return map_excel_columns(sheet, expected)


def run_validation(docname):
    doc = frappe.get_doc("Bulk Supplier Import", docname)
    try:
        file_doc = frappe.get_doc("File", {"file_url": doc.excel_file})
        wb = openpyxl.load_workbook(file_doc.get_full_path(), data_only=True)
        sheet = wb.active
        col_map = get_column_map(sheet)

        if "name" not in col_map:
            doc.db_set("status", "Failed")
            doc.db_set("validation_log", "❌ Missing required column in Excel header: Supplier Name")
            frappe.db.commit()
            return

        errors = []
        ok_rows = 0
        valid_supp_types = frappe.get_meta("Supplier").get_field("supplier_type").options.split("\n")

        for row_idx, row in enumerate(sheet.iter_rows(min_row=2, values_only=True), start=2):
            if not any(row):
                continue

            row_errors = []
            manual_id = get_excel_cell(row, col_map, "id")
            supplier_name = get_excel_cell(row, col_map, "name")
            supp_type = get_excel_cell(row, col_map, "supp_type")
            gstin = get_excel_cell(row, col_map, "gstin")

            if not supplier_name:
                row_errors.append("Supplier Name is mandatory.")

            if supp_type and supp_type not in valid_supp_types:
                row_errors.append(f"Invalid Supplier Type '{supp_type}'. Allowed: Company, Individual, Partnership.")

            if manual_id and frappe.db.exists("Supplier", manual_id):
                row_errors.append(f"Manual ID '{manual_id}' already exists.")

            if not manual_id and supplier_name and frappe.db.exists("Supplier", supplier_name):
                row_errors.append(f"Supplier with name '{supplier_name}' already exists.")

            if gstin and frappe.db.exists("Supplier", {"gstin": gstin}):
                row_errors.append(f"GSTIN '{gstin}' is already registered to another supplier.")

            if row_errors:
                errors.append(f"Row {row_idx} ❌ " + " | ".join(row_errors))
            else:
                ok_rows += 1

        if not errors:
            doc.db_set("status", "Validated")
            doc.db_set("validation_log", f"✅ {ok_rows} row(s) validated successfully.")
        else:
            doc.db_set("status", "Failed")
            doc.db_set("validation_log", "❌ Issues found:\n\n" + "\n".join(errors))
        frappe.db.commit()
    except Exception:
        doc.db_set("status", "Failed")
        doc.db_set("validation_log", f"❌ Error:\n{frappe.get_traceback()}")
        frappe.db.commit()


def run_processing(docname):
    doc = frappe.get_doc("Bulk Supplier Import", docname)
    try:
        file_doc = frappe.get_doc("File", {"file_url": doc.excel_file})
        wb = openpyxl.load_workbook(file_doc.get_full_path(), data_only=True)
        sheet = wb.active
        col_map = get_column_map(sheet)

        any_error = False
        created = []

        for row in sheet.iter_rows(min_row=2, values_only=True):
            if not any(row):
                continue

            manual_id = get_excel_cell(row, col_map, "id")
            series = get_excel_cell(row, col_map, "series")
            supplier_name = get_excel_cell(row, col_map, "name")
            supp_type = get_excel_cell(row, col_map, "supp_type") or "Company"
            gst_cat_raw = get_excel_cell(row, col_map, "gst_cat")
            gstin = get_excel_cell(row, col_map, "gstin")

            try:
                country = normalize_country(get_excel_cell(row, col_map, "country"), gstin)
                gst_cat = normalize_gst_category(gst_cat_raw, gstin, country)

                # 1. Create Supplier
                s_doc = frappe.new_doc("Supplier")
                if manual_id:
                    s_doc.name = manual_id
                    s_doc.flags.ignore_mandatory = True
                elif series:
                    s_doc.naming_series = series

                s_doc.supplier_name = supplier_name
                s_doc.supplier_type = supp_type
                s_doc.gst_category = gst_cat
                s_doc.gstin = gstin
                s_doc.insert(ignore_permissions=True)

                if manual_id and s_doc.name != manual_id:
                    frappe.db.set_value("Supplier", s_doc.name, "name", manual_id, update_modified=False)
                    s_doc.name = manual_id

                # 2. Create Address (supports 1-4 Address Line columns + deduplication)
                addr_lines = [
                    get_excel_cell(row, col_map, "addr1"),
                    get_excel_cell(row, col_map, "addr2"),
                    get_excel_cell(row, col_map, "addr3"),
                    get_excel_cell(row, col_map, "addr4"),
                ]
                city_raw = get_excel_cell(row, col_map, "city")
                state = get_excel_cell(row, col_map, "state")
                pincode = get_excel_cell(row, col_map, "pincode")

                addr_fields = build_clean_address_fields(addr_lines, city_raw, state, pincode, country)
                has_address = bool(addr_fields["address_line1"] or state)

                if has_address:
                    if not addr_fields["address_line1"] or not country:
                        frappe.throw("Address creation failed: Address Line 1 and Country are mandatory.")
                    if country.lower() == "india" and not state:
                        frappe.throw("Address creation failed: State is mandatory for Indian addresses.")

                    if country.lower() == "india" and pincode and (len(pincode) != 6 or not pincode.isdigit() or pincode.startswith("0")):
                        pincode = ""

                    addr = frappe.new_doc("Address")
                    addr.address_title = supplier_name
                    addr.address_type = "Billing"
                    addr.address_line1 = addr_fields["address_line1"]
                    if addr_fields["address_line2"]:
                        addr.address_line2 = addr_fields["address_line2"]
                    addr.city = addr_fields["city"] or state or country
                    addr.state = state
                    addr.pincode = pincode
                    addr.country = country
                    addr.gstin = gstin
                    addr.gst_category = gst_cat
                    addr.append("links", {"link_doctype": "Supplier", "link_name": s_doc.name})
                    addr.insert(ignore_permissions=True)

                # 3. Create Contact
                c_person = get_excel_cell(row, col_map, "contact_name")
                emails = split_contact_values(get_excel_cell(row, col_map, "email"), is_email=True)
                mobiles = split_contact_values(get_excel_cell(row, col_map, "mobile"), is_email=False)

                if c_person or emails or mobiles:
                    con = frappe.new_doc("Contact")
                    con.first_name = c_person or supplier_name
                    con.append("links", {"link_doctype": "Supplier", "link_name": s_doc.name})
                    con.flags.ignore_permissions = True
                    con.insert()

                    for em in emails:
                        con.add_email(em)
                    for mob in mobiles:
                        con.add_phone(mob)

                    con.save(ignore_permissions=True)

                # 4. Final Verification Message
                msg = f"Supplier {supplier_name} created successfully"
                details = []
                if has_address:
                    details.append("Address")
                if c_person or emails or mobiles:
                    details.append("Contact")
                if emails:
                    details.append(f"Email({', '.join(emails)})")
                if mobiles:
                    details.append(f"Mobile({', '.join(mobiles)})")

                if details:
                    msg += " with " + ", ".join(details)

                frappe.db.commit()
                created.append(f"✅ {msg}")
            except Exception as e:
                frappe.db.rollback()
                created.append(f"❌ {supplier_name}: {str(e)}")
                any_error = True

        doc.db_set("status", "Failed" if any_error else "Completed")
        doc.db_set("processing_log", "SUMMARY:\n" + "\n".join(created))
        frappe.db.commit()
    except Exception:
        doc.db_set("status", "Failed")
        doc.db_set("processing_log", f"❌ Error:\n{frappe.get_traceback()}")
        frappe.db.commit()
