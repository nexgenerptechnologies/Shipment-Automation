import frappe
import openpyxl
import zipfile
import os
from frappe.model.document import Document
from frappe.utils import get_site_path
from frappe.utils.file_manager import save_file


class BulkItemImport(Document):
    @frappe.whitelist()
    def start_validation(self):
        self.db_set("status", "Validating")
        self.db_set("validation_log", "⏳ Validating Excel data...")
        frappe.db.commit()
        frappe.enqueue(
            "shipment_automation.shipment_automation.doctype.bulk_item_import.bulk_item_import.run_validation",
            docname=self.name,
        )

    @frappe.whitelist()
    def start_processing(self):
        if self.status != "Validated":
            frappe.throw("Please validate the data first.")
        self.db_set("status", "Processing")
        self.db_set("processing_log", "⏳ Creating Items and linking images. Please refresh in a few seconds.")
        frappe.db.commit()
        frappe.enqueue(
            "shipment_automation.shipment_automation.doctype.bulk_item_import.bulk_item_import.run_processing",
            docname=self.name,
        )

    @frappe.whitelist()
    def download_template(self):
        wb = openpyxl.Workbook()
        ws = wb.active
        ws.title = "Item Import Template"

        headers = [
            "Item Code", "Item Name", "Description", "HSN/SAC",
            "Item Group", "Default Unit of Measure", "Maintain Stock"
        ]
        ws.append(headers)

        from openpyxl.styles import Font
        for cell in ws[1]:
            cell.font = Font(bold=True)

        # Add sample data
        ws.append(["ITEM001", "Sample Item 1", "Detailed Description", "8413", "All Item Groups", "Nos", "Yes"])

        file_path = get_site_path("public", "files", "Bulk_Item_Import_Template.xlsx")
        wb.save(file_path)

        return "/files/Bulk_Item_Import_Template.xlsx"


def clean_val(val):
    if val is None or str(val).strip().lower() == "none":
        return ""
    return str(val).strip()


def get_column_map(sheet):
    """Map header names in row 1 to column indices regardless of column order."""
    header_row = next(sheet.iter_rows(min_row=1, max_row=1, values_only=True), None)
    if not header_row:
        return {}

    expected = {
        "item_code": ["Item Code", "Item Code *"],
        "item_name": ["Item Name"],
        "description": ["Description"],
        "hsn_sac": ["HSN/SAC", "HSN", "HSN Code", "GST HSN Code"],
        "item_group": ["Item Group"],
        "uom": ["Default Unit of Measure", "UOM", "Stock UOM"],
        "maintain_stock": ["Maintain Stock", "Is Stock Item"],
    }

    mapping = {}
    for idx, cell in enumerate(header_row):
        if not cell:
            continue
        clean = str(cell).strip().lower()
        for key, aliases in expected.items():
            if key not in mapping and any(alias.lower() == clean for alias in aliases):
                mapping[key] = idx
    return mapping


def get_cell(row, col_map, key):
    idx = col_map.get(key)
    if idx is None or idx >= len(row):
        return ""
    return clean_val(row[idx])


def parse_maintain_stock(val):
    if not val:
        return 1
    return 1 if val.lower() in ("yes", "y", "1", "true") else 0


def ensure_item_group(item_group_name):
    """Create the Item Group under the root group if it does not already exist."""
    if not item_group_name:
        return "All Item Groups"

    if frappe.db.exists("Item Group", item_group_name):
        return item_group_name

    parent_group = "All Item Groups"
    if not frappe.db.exists("Item Group", parent_group):
        parent_group = (
            frappe.db.get_value("Item Group", {"is_group": 1, "parent_item_group": ["in", ["", None]]}, "name")
            or frappe.db.get_value("Item Group", {"is_group": 1}, "name")
        )

    ig = frappe.new_doc("Item Group")
    ig.item_group_name = item_group_name
    if parent_group:
        ig.parent_item_group = parent_group
    ig.is_group = 0
    ig.insert(ignore_permissions=True)
    return ig.name


def run_validation(docname):
    doc = frappe.get_doc("Bulk Item Import", docname)
    try:
        file_doc = frappe.get_doc("File", {"file_url": doc.item_excel})
        wb = openpyxl.load_workbook(file_doc.get_full_path(), data_only=True)
        sheet = wb.active
        col_map = get_column_map(sheet)

        if "item_code" not in col_map:
            doc.db_set("status", "Failed")
            doc.db_set("validation_log", "❌ Missing required column in Excel header: Item Code")
            frappe.db.commit()
            return

        errors = []
        new_item_groups = []
        existing_groups = set(frappe.get_all("Item Group", pluck="name"))
        uoms = set(frappe.get_all("UOM", pluck="name"))

        for i, row in enumerate(sheet.iter_rows(min_row=2, values_only=True), start=2):
            if not any(row):
                continue

            item_code = get_cell(row, col_map, "item_code")
            item_group = get_cell(row, col_map, "item_group")
            uom = get_cell(row, col_map, "uom")
            maintain_stock = get_cell(row, col_map, "maintain_stock")

            if not item_code:
                errors.append(f"Row {i}: Item Code is missing.")
            if item_group and item_group not in existing_groups and item_group not in new_item_groups:
                new_item_groups.append(item_group)
            if uom and uom not in uoms:
                errors.append(f"Row {i}: Default Unit of Measure '{uom}' does not exist.")
            if maintain_stock and maintain_stock.lower() not in ("yes", "no", "y", "n", "1", "0", "true", "false"):
                errors.append(f"Row {i}: Maintain Stock '{maintain_stock}' must be Yes or No.")

        if errors:
            doc.db_set("status", "Failed")
            doc.db_set("validation_log", "❌ Validation Errors:\n" + "\n".join(errors))
        else:
            log_msg = "✅ All rows validated successfully. Ready for processing."
            if new_item_groups:
                log_msg += "\n\nℹ️ New Item Groups to be created automatically:\n- " + "\n- ".join(new_item_groups)
            doc.db_set("status", "Validated")
            doc.db_set("validation_log", log_msg)
        frappe.db.commit()

    except Exception:
        doc.db_set("status", "Failed")
        doc.db_set("validation_log", f"❌ Error:\n{frappe.get_traceback()}")
        frappe.db.commit()


def run_processing(docname):
    doc = frappe.get_doc("Bulk Item Import", docname)
    try:
        file_doc = frappe.get_doc("File", {"file_url": doc.item_excel})
        wb = openpyxl.load_workbook(file_doc.get_full_path(), data_only=True)
        sheet = wb.active
        col_map = get_column_map(sheet)

        if "item_code" not in col_map:
            raise Exception("Missing required column in Excel header: Item Code")

        # Handle Zip images
        image_map = {}
        extract_path = None
        if doc.image_zip:
            zip_doc = frappe.get_doc("File", {"file_url": doc.image_zip})
            zip_path = zip_doc.get_full_path()
            extract_path = get_site_path("public", "files", f"temp_images_{doc.name}")

            if not os.path.exists(extract_path):
                os.makedirs(extract_path)

            with zipfile.ZipFile(zip_path, "r") as zip_ref:
                zip_ref.extractall(extract_path)
                for filename in os.listdir(extract_path):
                    code = os.path.splitext(filename)[0]
                    image_map[code] = os.path.join(extract_path, filename)

        summary = []
        created_groups = []
        created_count = 0

        for row in sheet.iter_rows(min_row=2, values_only=True):
            if not any(row):
                continue

            item_code = get_cell(row, col_map, "item_code")
            if not item_code:
                continue

            try:
                raw_item_group = get_cell(row, col_map, "item_group") or "All Item Groups"
                if not frappe.db.exists("Item Group", raw_item_group):
                    item_group = ensure_item_group(raw_item_group)
                    if item_group not in created_groups:
                        created_groups.append(item_group)
                else:
                    item_group = raw_item_group

                if frappe.db.exists("Item", item_code):
                    item = frappe.get_doc("Item", item_code)
                else:
                    item = frappe.new_doc("Item")
                    item.item_code = item_code

                item_name = get_cell(row, col_map, "item_name")
                description = get_cell(row, col_map, "description")
                hsn_sac = get_cell(row, col_map, "hsn_sac")
                uom = get_cell(row, col_map, "uom")
                maintain_stock = get_cell(row, col_map, "maintain_stock")

                if item_name:
                    item.item_name = item_name
                elif not item.item_name:
                    item.item_name = item_code

                if description:
                    item.description = description
                elif not item.description:
                    item.description = item.item_name

                if hsn_sac:
                    item.gst_hsn_code = hsn_sac

                item.item_group = item_group
                item.stock_uom = uom or item.stock_uom or "Nos"
                item.is_stock_item = parse_maintain_stock(maintain_stock)

                # Link Image from Zip
                if item_code in image_map:
                    img_path = image_map[item_code]
                    with open(img_path, "rb") as f:
                        file_content = f.read()
                        saved_file = save_file(os.path.basename(img_path), file_content, "Item", item_code, is_private=0)
                        item.image = saved_file.file_url

                item.save(ignore_permissions=True)
                frappe.db.commit()

                summary.append(f"✅ {item_code}: Created/Updated successfully")
                created_count += 1

            except Exception as e:
                frappe.db.rollback()
                summary.append(f"❌ {item_code}: {str(e)}")

        log_header = f"SUMMARY (Total Success: {created_count}):\n"
        if created_groups:
            log_header += f"📁 Created New Item Groups: {', '.join(created_groups)}\n"

        doc.db_set("status", "Completed")
        doc.db_set("processing_log", log_header + "\n".join(summary))
        frappe.db.commit()

        # Cleanup temp images
        if extract_path and os.path.exists(extract_path):
            import shutil
            shutil.rmtree(extract_path, ignore_errors=True)

    except Exception:
        doc.db_set("status", "Failed")
        doc.db_set("processing_log", f"❌ Critical Error:\n{frappe.get_traceback()}")
        frappe.db.commit()
