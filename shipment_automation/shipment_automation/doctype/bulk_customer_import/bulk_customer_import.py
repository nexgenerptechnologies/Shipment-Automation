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
    """Generates and downloads the Bulk Customer Import Excel template."""
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "Bulk Customer Import"

    headers = [
        "Customer ID (Leave blank for Auto)", "Naming Series", "Customer Name",
        "Customer Type", "Customer Group", "Territory", "GST Category", "GSTIN",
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

    frappe.response["filename"] = "Bulk_Customer_Import_Template.xlsx"
    frappe.response["filecontent"] = output.getvalue()
    frappe.response["type"] = "binary"


class BulkCustomerImport(Document):

    @frappe.whitelist()
    def start_validation(self):
        self.db_set("status", "Validating")
        self.db_set("validation_log", "⏳ Validation in progress. Please refresh in a few seconds.")
        frappe.db.commit()
        frappe.enqueue(
            "shipment_automation.shipment_automation.doctype.bulk_customer_import.bulk_customer_import.run_validation",
            queue="long", timeout=3600, docname=self.name,
        )
        return "Validation started. Refresh in a few seconds."

    @frappe.whitelist()
    def start_processing(self):
        if self.status != "Validated":
            frappe.throw("Please validate the data first.")
        self.db_set("status", "Processing")
        self.db_set("processing_log", "⏳ Creating Customers, Addresses & Contacts. Please refresh in a few seconds.")
        frappe.db.commit()
        frappe.enqueue(
            "shipment_automation.shipment_automation.doctype.bulk_customer_import.bulk_customer_import.run_processing",
            queue="long", timeout=3600, docname=self.name,
        )
        return "Processing started. Refresh in a few seconds."


def get_column_map(sheet):
    expected = {
        "id": ["Customer ID (Leave blank for Auto)", "Customer ID"],
        "series": ["Naming Series"],
        "name": ["Customer Name"],
        "type": ["Customer Type"],
        "group": ["Customer Group"],
        "territory": ["Territory"],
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
    doc = frappe.get_doc("Bulk Customer Import", docname)
    try:
        file_doc = frappe.get_doc("File", {"file_url": doc.excel_file})
        wb = openpyxl.load_workbook(file_doc.get_full_path(), data_only=True)
        sheet = wb.active
        col_map = get_column_map(sheet)

        if "name" not in col_map:
            doc.db_set("status", "Failed")
            doc.db_set("validation_log", "❌ Missing required column in Excel header: Customer Name")
            frappe.db.commit()
            return

        errors = []
        ok_rows = 0

        for row_idx, row in enumerate(sheet.iter_rows(min_row=2, values_only=True), start=2):
            if not any(row):
                continue

            row_errors = []
            manual_id = get_excel_cell(row, col_map, "id")
            customer_name = get_excel_cell(row, col_map, "name")
            group = get_excel_cell(row, col_map, "group")
            territory = get_excel_cell(row, col_map, "territory")
            gstin = get_excel_cell(row, col_map, "gstin")

            if not customer_name:
                row_errors.append("Customer Name is mandatory.")

            if group:
                if not frappe.db.exists("Customer Group", group):
                    row_errors.append(f"Customer Group '{group}' not found.")
                elif frappe.db.get_value("Customer Group", group, "is_group"):
                    row_errors.append(f"Customer Group '{group}' is a Group node; select a non-group Customer Group.")

            if territory:
                if not frappe.db.exists("Territory", territory):
                    row_errors.append(f"Territory '{territory}' not found.")
                elif frappe.db.get_value("Territory", territory, "is_group"):
                    row_errors.append(f"Territory '{territory}' is a Group node; select a non-group Territory.")

            if manual_id and frappe.db.exists("Customer", manual_id):
                row_errors.append(f"Manual ID '{manual_id}' already exists.")

            if not manual_id and customer_name and frappe.db.exists("Customer", customer_name):
                row_errors.append(f"Customer with name '{customer_name}' already exists.")

            if gstin and frappe.db.exists("Customer", {"gstin": gstin}):
                row_errors.append(f"GSTIN '{gstin}' is already registered to another customer.")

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
    doc = frappe.get_doc("Bulk Customer Import", docname)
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
            customer_name = get_excel_cell(row, col_map, "name")
            cust_type = get_excel_cell(row, col_map, "type") or "Company"
            group = get_excel_cell(row, col_map, "group")
            territory = get_excel_cell(row, col_map, "territory")
            gst_cat_raw = get_excel_cell(row, col_map, "gst_cat")
            gstin = get_excel_cell(row, col_map, "gstin")

            if group and frappe.db.get_value("Customer Group", group, "is_group"):
                created.append(f"❌ {customer_name}: Cannot select a Group type Customer Group ({group}).")
                any_error = True
                continue

            if territory and frappe.db.get_value("Territory", territory, "is_group"):
                created.append(f"❌ {customer_name}: Cannot select a Group type Territory ({territory}).")
                any_error = True
                continue

            try:
                country = normalize_country(get_excel_cell(row, col_map, "country"), gstin)
                gst_cat = normalize_gst_category(gst_cat_raw, gstin, country)

                # 1. Create Customer
                c_doc = frappe.new_doc("Customer")
                if manual_id:
                    c_doc.name = manual_id
                    c_doc.flags.ignore_mandatory = True
                elif series:
                    c_doc.naming_series = series

                c_doc.customer_name = customer_name
                c_doc.customer_type = cust_type
                if group:
                    c_doc.customer_group = group
                if territory:
                    c_doc.territory = territory

                c_doc.gst_category = gst_cat
                c_doc.gstin = gstin
                c_doc.insert(ignore_permissions=True)

                if manual_id and c_doc.name != manual_id:
                    frappe.db.set_value("Customer", c_doc.name, "name", manual_id, update_modified=False)
                    c_doc.name = manual_id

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
                    addr.address_title = customer_name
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
                    addr.append("links", {"link_doctype": "Customer", "link_name": c_doc.name})
                    addr.insert(ignore_permissions=True)

                # 3. Create Contact
                c_person = get_excel_cell(row, col_map, "contact_name")
                emails = split_contact_values(get_excel_cell(row, col_map, "email"), is_email=True)
                mobiles = split_contact_values(get_excel_cell(row, col_map, "mobile"), is_email=False)

                if c_person or emails or mobiles:
                    con = frappe.new_doc("Contact")
                    con.first_name = c_person or customer_name
                    con.append("links", {"link_doctype": "Customer", "link_name": c_doc.name})
                    con.flags.ignore_permissions = True
                    con.insert()

                    for em in emails:
                        con.add_email(em)
                    for mob in mobiles:
                        con.add_phone(mob)

                    con.save(ignore_permissions=True)

                # 4. Final Verification Message
                msg = f"Customer {customer_name} created successfully"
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
                created.append(f"❌ {customer_name}: {str(e)}")
                any_error = True

        doc.db_set("status", "Failed" if any_error else "Completed")
        doc.db_set("processing_log", "SUMMARY:\n" + "\n".join(created))
        frappe.db.commit()
    except Exception:
        doc.db_set("status", "Failed")
        doc.db_set("processing_log", f"❌ Error:\n{frappe.get_traceback()}")
        frappe.db.commit()
