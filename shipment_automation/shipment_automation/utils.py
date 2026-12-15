import re
import datetime
import frappe
from frappe.utils import getdate, flt, nowdate


def parse_excel_date(date_val):
    """
    STRICTLY forces DD/MM/YYYY parsing.
    Handles Excel date objects (swapping MM/DD if needed) and string formats.
    """
    if not date_val:
        return None
    
    # CASE 1: Date Object from Excel
    if isinstance(date_val, (datetime.datetime, datetime.date)):
        # If day <= 12, check if Excel/System swapped it to MM/DD
        if date_val.day <= 12:
             try:
                 return datetime.date(date_val.year, date_val.day, date_val.month).strftime("%Y-%m-%d")
             except ValueError:
                 return date_val.strftime("%Y-%m-%d")
        return date_val.strftime("%Y-%m-%d")

    # CASE 2: String/Text
    if isinstance(date_val, str):
        date_str = date_val.strip()
        for fmt in ["%d/%m/%Y", "%d-%m-%Y", "%d.%m.%Y", "%Y-%m-%d"]:
            try:
                dt = datetime.datetime.strptime(date_str, fmt)
                return dt.strftime("%Y-%m-%d")
            except ValueError:
                continue
    
    try:
        res = getdate(date_val)
        return res.strftime("%Y-%m-%d") if res else None
    except:
        return None


def clean_excel_val(val):
    """Normalize an Excel cell value to a clean string."""
    if val is None:
        return ""
    if isinstance(val, float) and val.is_integer():
        return str(int(val))
    s = str(val).strip()
    if s.lower() == "none":
        return ""
    return s


def map_excel_columns(sheet, expected_aliases):
    """Map Row 1 header names to column indices regardless of column order."""
    header_row = next(sheet.iter_rows(min_row=1, max_row=1, values_only=True), None)
    if not header_row:
        return {}
    mapping = {}
    for idx, cell in enumerate(header_row):
        if not cell:
            continue
        clean = str(cell).strip().lower()
        for key, aliases in expected_aliases.items():
            if key not in mapping and any(alias.lower() == clean for alias in aliases):
                mapping[key] = idx
    return mapping


def get_excel_cell(row, col_map, key):
    """Safely read a cell from an Excel row using col_map; returns '' if column is missing."""
    idx = col_map.get(key)
    if idx is None or idx >= len(row):
        return ""
    return clean_excel_val(row[idx])


def normalize_country(country, gstin=""):
    """Normalize country name (e.g. 'CHINA' -> 'China') and default to 'India'."""
    c = clean_excel_val(country)
    if not c:
        return "India"
    if frappe.db.exists("Country", c):
        return frappe.db.get_value("Country", c, "name") or c
    titled = c.title()
    if frappe.db.exists("Country", titled):
        return frappe.db.get_value("Country", titled, "name") or titled
    return titled


def normalize_gst_category(gst_cat, gstin="", country="India"):
    """Map common Excel GST Category labels to valid ERPNext options."""
    cat = clean_excel_val(gst_cat)
    low = cat.lower()
    if low in ("registered", "registered regular"):
        return "Registered Regular"
    if low == "overseas":
        return "Overseas"
    if low == "unregistered":
        return "Unregistered"
    if not cat:
        if gstin:
            return "Registered Regular"
        if country and country.lower() != "india":
            return "Overseas"
    return cat


def _dedupe_lines(lines):
    """Remove empty lines and exact or prefix-duplicate lines, keeping the most complete version."""
    kept = []
    for raw in lines:
        line = re.sub(r"\s+", " ", raw or "").strip(" ,")
        if not line:
            continue
        low = line.lower()
        replaced = False
        skip = False
        for i, existing in enumerate(kept):
            ex_low = existing.lower()
            if low == ex_low or ex_low.startswith(low):
                skip = True
                break
            if low.startswith(ex_low):
                kept[i] = line
                replaced = True
                break
        if not skip and not replaced:
            kept.append(line)
    return kept


def build_clean_address_fields(addr_lines, city="", state="", pincode="", country="India"):
    """
    Combine 1-4 Address Line columns into ERPNext's address_line1 & address_line2,
    extract City if blank, and strip duplicate City/State/Pincode/Country tokens.
    """
    non_empty = [clean_excel_val(a) for a in addr_lines if clean_excel_val(a)]
    if not non_empty:
        return {"address_line1": "", "address_line2": "", "city": clean_excel_val(city)}

    address_line1 = non_empty[0]
    tail_lines = _dedupe_lines(non_empty[1:])

    city_val = clean_excel_val(city)
    state_val = clean_excel_val(state)
    pin_val = clean_excel_val(pincode)
    country_val = clean_excel_val(country)

    # Tokens to strip from tail segments
    strip_exact = set()
    for val in (state_val, country_val):
        if val:
            strip_exact.add(val.lower())
    if state_val.lower() == "uttar pradesh":
        strip_exact.update({"up", "u.p.", "u.p"})
    elif state_val.lower() == "gujarat":
        strip_exact.update({"guj", "guj."})
    elif state_val.lower() == "rajasthan":
        strip_exact.update({"raj", "raj."})
    elif state_val.lower() == "maharashtra":
        strip_exact.update({"maharastra"})
    elif state_val.lower() == "tamilnadu":
        strip_exact.update({"tamil nadu"})

    cleaned_segments = []
    seen_seg = set()

    for line in tail_lines:
        # Remove postal/pin code phrases and raw pincode
        work = line
        work = re.sub(r"(?i)\b(?:pin\s*code|pincode|posta[l]?\s*code|zip)\s*[:\-]?\s*\d*\b", "", work)
        if pin_val:
            work = re.sub(rf"(?i)[,\-\s]*\b{re.escape(pin_val)}\b", "", work)
        # Remove trailing 6-digit Indian pincodes even if slightly different
        work = re.sub(r"(?i)[,\-\s]+\b\d{6}\b\s*$", "", work)
        # Remove PAN NO. artifacts
        work = re.sub(r"(?i)\bPAN\s*NO\.?\s*:\s*[A-Z0-9]+", "", work)

        for raw_seg in work.split(","):
            seg = re.sub(r"\s+", " ", raw_seg).strip(" ,.-:")
            if not seg:
                continue
            seg_low = seg.lower()
            # Skip pure numbers (e.g. standalone pincode)
            if seg.isdigit():
                continue
            # Skip exact state/country matches
            if seg_low in strip_exact:
                continue
            # Skip truncated state prefix like 'Uttar' when state is 'Uttar Pradesh'
            if state_val and len(seg_low) >= 4 and state_val.lower().startswith(seg_low):
                continue
            # Also strip trailing state/country attached without comma (e.g. 'MUMBAI MAHARASHTRA'),
            # but preserve 'New Delhi', 'Central Delhi', 'South Delhi', etc.
            directional_prefixes = ("new ", "old ", "central ", "north ", "south ", "east ", "west ", "greater ", "north east ", "north west ", "south east ", "south west ")
            if not (state_val.lower() == "delhi" and seg_low.startswith(directional_prefixes)):
                for rem in sorted(strip_exact, key=len, reverse=True):
                    if seg_low.endswith(" " + rem):
                        seg = seg[: len(seg) - len(rem) - 1].strip(" ,.-:")
                        seg_low = seg.lower()
            if not seg or seg_low in strip_exact or seg.isdigit():
                continue
            if seg_low not in seen_seg:
                seen_seg.add(seg_low)
                cleaned_segments.append(seg)

    # Extract City if blank
    if not city_val:
        if cleaned_segments:
            # Prefer a clean city-like segment (often the last or second-to-last segment)
            city_val = cleaned_segments[-1]
        elif state_val:
            city_val = state_val
        elif country_val:
            city_val = country_val

    # Strip city from address_line2 segments if it was provided or extracted
    final_line2_segments = []
    city_low = city_val.lower() if city_val else ""
    for seg in cleaned_segments:
        if city_low and seg.lower() == city_low:
            continue
        final_line2_segments.append(seg)

    address_line2 = ", ".join(final_line2_segments)
    if len(address_line2) > 200:
        address_line2 = address_line2[:200].rsplit(",", 1)[0].strip()

    return {
        "address_line1": address_line1,
        "address_line2": address_line2,
        "city": city_val,
    }


def split_contact_values(val, is_email=False):
    """Split semicolon/comma/slash-separated emails or phone numbers cleanly."""
    raw = clean_excel_val(val)
    if not raw:
        return []
    parts = re.split(r"[;,/]+", raw)
    results = []
    for p in parts:
        item = p.strip().strip("'\"")
        if not item:
            continue
        if is_email:
            if "@" in item and "." in item.split("@")[-1]:
                results.append(item)
        else:
            results.append(item)
    return results


def validate_2_of_3(doc_item, excel_code, excel_name, excel_desc):
    """
    Validates that at least 2 out of 3 fields match between the ERPNext Item and Excel row.
    """
    score = 0
    if str(doc_item.item_code).strip() == str(excel_code).strip(): score += 1
    if str(doc_item.item_name).strip() == str(excel_name).strip(): score += 1
    if str(doc_item.description).strip() == str(excel_desc).strip(): score += 1
    return score >= 2

def check_rate_precision(val1, val2, precision=7):
    """
    Compares two rates with high decimal precision.
    """
    diff = abs(flt(val1) - flt(val2))
    return diff <= (10 ** -precision)

def cleanup_old_import_logs():
    """
    Daily scheduled job to delete import logs older than 60 days.
    Also deletes the associated physical files to save disk space.
    """
    days = 60
    doctypes = [
        "Bulk PO Import", "Bulk Purchase Receipt Import", "Bulk Purchase Invoice Import",
        "Bulk Supplier Import", "Bulk Customer Import", "Bulk Sales Order Import",
        "Bulk Delivery Note Import", "Bulk Sales Invoice Import", "Bulk Journal Entry Import",
        "Bulk Stock Entry Import", "Bulk Employee Import"
    ]
    
    for dt in doctypes:
        if not frappe.db.exists("DocType", dt): continue
        
        # Find records older than 60 days
        old_records = frappe.get_all(dt, filters={
            "creation": ["<", frappe.utils.add_days(nowdate(), -days)]
        })
        
        for record in old_records:
            doc = frappe.get_doc(dt, record.name)
            
            # Delete attached files first
            attachments = frappe.get_all("File", filters={
                "attached_to_doctype": dt,
                "attached_to_name": record.name
            })
            for f in attachments:
                frappe.delete_doc("File", f.name, ignore_permissions=True)
            
            # Delete the record itself
            frappe.delete_doc(dt, record.name, ignore_permissions=True)
            
    frappe.db.commit()
