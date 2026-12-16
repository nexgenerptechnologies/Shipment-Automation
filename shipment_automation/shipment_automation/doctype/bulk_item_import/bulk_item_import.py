import frappe
import openpyxl
import zipfile
import os
from frappe.model.document import Document
from frappe.utils import flt, get_site_path, nowdate
from frappe.utils.file_manager import save_file
from shipment_automation.shipment_automation.utils import (
    clean_excel_val,
    map_excel_columns,
    get_excel_cell,
    parse_excel_date,
)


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
        self.db_set("processing_log", "⏳ Creating/Updating Items and Stock. Please refresh in a few seconds.")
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
            "Item Group", "Default Unit of Measure", "Maintain Stock",
            "Qty", "Valuation rate", "Posting Date", "Purpose", "Warehouse",
        ]
        ws.append(headers)

        from openpyxl.styles import Font
        for cell in ws[1]:
            cell.font = Font(bold=True)

        # Sample row with Purpose fixed to Opening Stock
        ws.append([
            "ITEM001", "Sample Item 1", "Detailed Description", "8413",
            "All Item Groups", "Nos", "Yes",
            "", "", "", "Opening Stock", "",
        ])

        file_path = get_site_path("public", "files", "Bulk_Item_Import_Template.xlsx")
        wb.save(file_path)

        return "/files/Bulk_Item_Import_Template.xlsx"


def clean_val(val):
    return clean_excel_val(val)


def get_column_map(sheet):
    """Map header names in row 1 to column indices regardless of column order."""
    expected = {
        "item_code": ["Item Code", "Item Code *"],
        "item_name": ["Item Name"],
        "description": ["Description"],
        "hsn_sac": ["HSN/SAC", "HSN", "HSN Code", "GST HSN Code"],
        "item_group": ["Item Group"],
        "uom": ["Default Unit of Measure", "UOM", "Stock UOM"],
        "maintain_stock": ["Maintain Stock", "Is Stock Item"],
        "qty": ["Qty", "Quantity", "Opening Stock"],
        "valuation_rate": ["Valuation rate", "Valuation Rate", "Rate"],
        "posting_date": ["Posting Date", "Date"],
        "purpose": ["Purpose"],
        "warehouse": ["Warehouse"],
    }
    return map_excel_columns(sheet, expected)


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
        warehouses = set(frappe.get_all("Warehouse", pluck="name"))
        stock_rows_count = 0

        for i, row in enumerate(sheet.iter_rows(min_row=2, values_only=True), start=2):
            if not any(row):
                continue

            item_code = get_excel_cell(row, col_map, "item_code")
            item_group = get_excel_cell(row, col_map, "item_group")
            uom = get_excel_cell(row, col_map, "uom")
            maintain_stock = get_excel_cell(row, col_map, "maintain_stock")

            if not item_code:
                errors.append(f"Row {i}: Item Code is missing.")
            if item_group and item_group not in existing_groups and item_group not in new_item_groups:
                new_item_groups.append(item_group)
            if uom and uom not in uoms:
                errors.append(f"Row {i}: Default Unit of Measure '{uom}' does not exist.")
            if maintain_stock and maintain_stock.lower() not in ("yes", "no", "y", "n", "1", "0", "true", "false"):
                errors.append(f"Row {i}: Maintain Stock '{maintain_stock}' must be Yes or No.")

            # Only validate Stock columns if Qty is provided
            qty_raw = get_excel_cell(row, col_map, "qty")
            if qty_raw != "":
                stock_rows_count += 1
                try:
                    qty_num = float(qty_raw)
                    if qty_num < 0:
                        errors.append(f"Row {i}: Qty cannot be negative ({qty_raw}).")
                except ValueError:
                    errors.append(f"Row {i}: Invalid Qty '{qty_raw}'.")

                warehouse = get_excel_cell(row, col_map, "warehouse")
                if not warehouse:
                    errors.append(f"Row {i}: Warehouse is mandatory when Qty is provided.")
                elif warehouse not in warehouses:
                    errors.append(f"Row {i}: Warehouse '{warehouse}' does not exist.")

                if maintain_stock and maintain_stock.lower() in ("no", "n", "0", "false"):
                    errors.append(f"Row {i}: Maintain Stock must be Yes when Qty is provided.")
                elif not maintain_stock and item_code and frappe.db.exists("Item", item_code):
                    if not frappe.db.get_value("Item", item_code, "is_stock_item"):
                        errors.append(f"Row {i}: Item '{item_code}' has Maintain Stock = No; cannot update stock.")

                val_rate_raw = get_excel_cell(row, col_map, "valuation_rate")
                if val_rate_raw != "":
                    try:
                        if float(val_rate_raw) < 0:
                            errors.append(f"Row {i}: Valuation rate cannot be negative ({val_rate_raw}).")
                    except ValueError:
                        errors.append(f"Row {i}: Invalid Valuation rate '{val_rate_raw}'.")

                posting_date_idx = col_map.get("posting_date")
                if posting_date_idx is not None and posting_date_idx < len(row) and row[posting_date_idx]:
                    if not parse_excel_date(row[posting_date_idx]):
                        errors.append(f"Row {i}: Invalid Posting Date (Use DD/MM/YYYY).")

                purpose = get_excel_cell(row, col_map, "purpose")
                if purpose and purpose not in ("Opening Stock", "Stock Reconciliation"):
                    errors.append(f"Row {i}: Purpose '{purpose}' must be 'Opening Stock' or 'Stock Reconciliation'.")

        if errors:
            doc.db_set("status", "Failed")
            doc.db_set("validation_log", "❌ Validation Errors:\n" + "\n".join(errors))
        else:
            log_msg = "✅ All rows validated successfully. Ready for processing."
            if new_item_groups:
                log_msg += "\n\nℹ️ New Item Groups to be created automatically:\n- " + "\n- ".join(new_item_groups)
            if stock_rows_count:
                log_msg += f"\n\n📦 {stock_rows_count} row(s) queued for Stock Reconciliation."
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
        stock_groups = {}

        for row in sheet.iter_rows(min_row=2, values_only=True):
            if not any(row):
                continue

            item_code = get_excel_cell(row, col_map, "item_code")
            if not item_code:
                continue

            try:
                is_existing = bool(frappe.db.exists("Item", item_code))
                item_name = get_excel_cell(row, col_map, "item_name")
                description = get_excel_cell(row, col_map, "description")
                hsn_sac = get_excel_cell(row, col_map, "hsn_sac")
                raw_item_group = get_excel_cell(row, col_map, "item_group")
                uom = get_excel_cell(row, col_map, "uom")
                maintain_stock = get_excel_cell(row, col_map, "maintain_stock")

                if is_existing:
                    # Only update fields that were actually provided in Excel
                    needs_save = False
                    item = frappe.get_doc("Item", item_code)

                    if raw_item_group:
                        if not frappe.db.exists("Item Group", raw_item_group):
                            item_group = ensure_item_group(raw_item_group)
                            if item_group not in created_groups:
                                created_groups.append(item_group)
                        else:
                            item_group = raw_item_group
                        if item.item_group != item_group:
                            item.item_group = item_group
                            needs_save = True

                    if item_name and item.item_name != item_name:
                        item.item_name = item_name
                        needs_save = True
                    if description and item.description != description:
                        item.description = description
                        needs_save = True
                    if hsn_sac and item.gst_hsn_code != hsn_sac:
                        item.gst_hsn_code = hsn_sac
                        needs_save = True
                    if uom and item.stock_uom != uom:
                        item.stock_uom = uom
                        needs_save = True
                    if maintain_stock:
                        ms_val = parse_maintain_stock(maintain_stock)
                        if item.is_stock_item != ms_val:
                            item.is_stock_item = ms_val
                            needs_save = True

                    if item_code in image_map:
                        img_path = image_map[item_code]
                        with open(img_path, "rb") as f:
                            saved_file = save_file(os.path.basename(img_path), f.read(), "Item", item_code, is_private=0)
                            item.image = saved_file.file_url
                            needs_save = True

                    if needs_save:
                        item.save(ignore_permissions=True)
                        frappe.db.commit()
                        summary.append(f"✅ {item_code}: Updated Item Master")
                    else:
                        summary.append(f"ℹ️ {item_code}: Existing Item (no Master changes)")
                    created_count += 1
                else:
                    target_group = raw_item_group or "All Item Groups"
                    if not frappe.db.exists("Item Group", target_group):
                        item_group = ensure_item_group(target_group)
                        if item_group not in created_groups:
                            created_groups.append(item_group)
                    else:
                        item_group = target_group

                    item = frappe.new_doc("Item")
                    item.item_code = item_code
                    item.item_name = item_name or item_code
                    item.description = description or item.item_name
                    if hsn_sac:
                        item.gst_hsn_code = hsn_sac
                    item.item_group = item_group
                    item.stock_uom = uom or "Nos"
                    item.is_stock_item = parse_maintain_stock(maintain_stock)

                    if item_code in image_map:
                        img_path = image_map[item_code]
                        with open(img_path, "rb") as f:
                            saved_file = save_file(os.path.basename(img_path), f.read(), "Item", item_code, is_private=0)
                            item.image = saved_file.file_url

                    item.save(ignore_permissions=True)
                    frappe.db.commit()
                    summary.append(f"✅ {item_code}: Created Item Master")
                    created_count += 1

                # Queue Stock Reconciliation row if Qty is provided
                qty_raw = get_excel_cell(row, col_map, "qty")
                if qty_raw != "":
                    warehouse = get_excel_cell(row, col_map, "warehouse")
                    val_rate_raw = get_excel_cell(row, col_map, "valuation_rate")
                    posting_date_idx = col_map.get("posting_date")
                    raw_pd = row[posting_date_idx] if posting_date_idx is not None and posting_date_idx < len(row) else None
                    posting_date = parse_excel_date(raw_pd) or nowdate()
                    purpose = get_excel_cell(row, col_map, "purpose") or "Opening Stock"

                    key = (posting_date, purpose)
                    if key not in stock_groups:
                        stock_groups[key] = []
                    stock_groups[key].append({
                        "item_code": item_code,
                        "warehouse": warehouse,
                        "qty": flt(qty_raw),
                        "valuation_rate": flt(val_rate_raw) if val_rate_raw != "" else None,
                    })

            except Exception as e:
                frappe.db.rollback()
                summary.append(f"❌ {item_code}: {str(e)}")

        # Create Stock Reconciliation documents for queued stock rows
        stock_logs = []
        for (posting_date, purpose), items in stock_groups.items():
            try:
                company = frappe.db.get_value("Warehouse", items[0]["warehouse"], "company")
                sr = frappe.new_doc("Stock Reconciliation")
                sr.company = company
                sr.purpose = purpose
                sr.set_posting_time = 1
                sr.posting_date = posting_date
                if purpose == "Opening Stock" and company:
                    temp_acc = frappe.db.get_value(
                        "Account",
                        {"company": company, "account_name": ["like", "%Temporary Opening%"]},
                        "name",
                    )
                    if temp_acc:
                        sr.expense_account = temp_acc

                for entry in items:
                    row_dict = {
                        "item_code": entry["item_code"],
                        "warehouse": entry["warehouse"],
                        "qty": entry["qty"],
                    }
                    if entry["valuation_rate"] is not None:
                        row_dict["valuation_rate"] = entry["valuation_rate"]
                    sr.append("items", row_dict)

                sr.insert(ignore_permissions=True)
                frappe.db.commit()
                stock_logs.append(
                    f"✅ Stock Reconciliation {sr.name} created (Draft) for {len(items)} item(s) [{purpose} on {posting_date}]"
                )
            except Exception as e:
                frappe.db.rollback()
                stock_logs.append(f"❌ Stock Reconciliation ({purpose} on {posting_date}): {str(e)}")

        log_header = f"SUMMARY (Total Items Processed: {created_count}):\n"
        if created_groups:
            log_header += f"📁 Created New Item Groups: {', '.join(created_groups)}\n"
        if stock_logs:
            log_header += "\n📦 STOCK RECONCILIATION:\n" + "\n".join(stock_logs) + "\n\n"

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
