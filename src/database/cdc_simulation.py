import datetime
import random
import sqlite3
from src.database.db_helper import get_db_connection, execute_query

CARRIERS = ["FedEx", "DHL", "UPS", "Maersk", "CMA CGM"]

def simulate_cdc():
    conn = get_db_connection("oltp")
    is_sqlite = isinstance(conn, sqlite3.Connection)
    prefix = "oltp_" if is_sqlite else ""
    cursor = conn.cursor()
    
    print("Running CDC Simulation Step...")
    now = datetime.datetime.now()
    
    # 1. Promote 'Pending' POs to 'Approved'
    query_select_pending = f"SELECT id, total_amount FROM {prefix}purchase_orders WHERE status = 'Pending' LIMIT 3;"
    cursor.execute(query_select_pending)
    pending_pos = cursor.fetchall()
    
    for po in pending_pos:
        po_id = po[0] if not isinstance(po, dict) else po["id"]
        update_query = f"""
            UPDATE {prefix}purchase_orders 
            SET status = 'Approved', updated_at = %s 
            WHERE id = %s
        """ if not is_sqlite else f"""
            UPDATE {prefix}purchase_orders 
            SET status = 'Approved', updated_at = ? 
            WHERE id = ?
        """
        execute_query(conn, update_query, (str(now), po_id))
        print(f"CDC: Updated PO {po_id} to Approved.")

    # 2. Promote 'Approved' POs to 'Shipped' and Create Shipments
    query_select_approved = f"SELECT id, supplier_id, expected_delivery FROM {prefix}purchase_orders WHERE status = 'Approved' LIMIT 2;"
    cursor.execute(query_select_approved)
    approved_pos = cursor.fetchall()
    
    for po in approved_pos:
        po_id = po[0] if not isinstance(po, dict) else po["id"]
        supplier_id = po[1] if not isinstance(po, dict) else po["supplier_id"]
        expected_delivery = po[2] if not isinstance(po, dict) else po["expected_delivery"]
        
        # Update PO Status to Shipped
        update_query = f"""
            UPDATE {prefix}purchase_orders 
            SET status = 'Shipped', updated_at = %s 
            WHERE id = %s
        """ if not is_sqlite else f"""
            UPDATE {prefix}purchase_orders 
            SET status = 'Shipped', updated_at = ? 
            WHERE id = ?
        """
        execute_query(conn, update_query, (str(now), po_id))
        
        # Get supplier details for shipment origin
        cursor.execute(f"SELECT location FROM {prefix}suppliers WHERE id = %s" if not is_sqlite else f"SELECT location FROM {prefix}suppliers WHERE id = ?", (supplier_id,))
        supplier_loc_row = cursor.fetchone()
        origin = supplier_loc_row[0] if supplier_loc_row else "Unknown Source"
        
        # Get random warehouse destination
        cursor.execute(f"SELECT location FROM {prefix}warehouses ORDER BY RANDOM() LIMIT 1")
        wh_row = cursor.fetchone()
        destination = wh_row[0] if wh_row else "Unknown Warehouse"
        
        shipment_id = f"SH-CDC-{random.randint(1000, 9999)}"
        est_arrival = datetime.datetime.strptime(expected_delivery, "%Y-%m-%d") + datetime.timedelta(days=random.randint(1, 3)) if isinstance(expected_delivery, str) else expected_delivery
        carrier = random.choice(CARRIERS)
        
        shipment_insert = f"""
            INSERT INTO {prefix}shipments (id, order_id, status, origin, destination, estimated_arrival, carrier_name, updated_at)
            VALUES (%s, %s, 'In Transit', %s, %s, %s, %s, %s)
        """ if not is_sqlite else f"""
            INSERT INTO {prefix}shipments (id, order_id, status, origin, destination, estimated_arrival, carrier_name, updated_at)
            VALUES (?, ?, 'In Transit', ?, ?, ?, ?, ?)
        """
        execute_query(conn, shipment_insert, (shipment_id, po_id, origin, destination, str(est_arrival), carrier, str(now)))
        print(f"CDC: Shipped PO {po_id} -> Created Shipment {shipment_id}.")

    # 3. Update 'In Transit' Shipments to 'Delayed' or 'Delivered'
    query_select_transit = f"SELECT id, estimated_arrival FROM {prefix}shipments WHERE status = 'In Transit' LIMIT 2;"
    cursor.execute(query_select_transit)
    transit_shipments = cursor.fetchall()
    
    for sh in transit_shipments:
        sh_id = sh[0] if not isinstance(sh, dict) else sh["id"]
        est_arrival = sh[1] if not isinstance(sh, dict) else sh["estimated_arrival"]
        
        new_status = random.choice(["Delayed", "Delivered"])
        act_arrival = str(now) if new_status == "Delivered" else None
        
        update_query = f"""
            UPDATE {prefix}shipments 
            SET status = %s, actual_arrival = %s, updated_at = %s 
            WHERE id = %s
        """ if not is_sqlite else f"""
            UPDATE {prefix}shipments 
            SET status = ?, actual_arrival = ?, updated_at = ? 
            WHERE id = ?
        """
        execute_query(conn, update_query, (new_status, act_arrival, str(now), sh_id))
        print(f"CDC: Updated Shipment {sh_id} to {new_status}.")

    # 4. Modify Warehouse Utilization randomly
    query_select_wh = f"SELECT id, current_utilization FROM {prefix}warehouses;"
    cursor.execute(query_select_wh)
    warehouses = cursor.fetchall()
    
    for wh in warehouses:
        wh_id = wh[0] if not isinstance(wh, dict) else wh["id"]
        curr_util = wh[1] if not isinstance(wh, dict) else wh["current_utilization"]
        # adjust utilization by +/- up to 5%
        new_util = max(0.0, min(100.0, float(curr_util) + random.uniform(-5.0, 5.0)))
        
        update_query = f"""
            UPDATE {prefix}warehouses 
            SET current_utilization = %s, updated_at = %s 
            WHERE id = %s
        """ if not is_sqlite else f"""
            UPDATE {prefix}warehouses 
            SET current_utilization = ?, updated_at = ? 
            WHERE id = ?
        """
        execute_query(conn, update_query, (round(new_util, 2), str(now), wh_id))
        
    print("CDC Simulation Step complete!")
    conn.close()

if __name__ == "__main__":
    simulate_cdc()
