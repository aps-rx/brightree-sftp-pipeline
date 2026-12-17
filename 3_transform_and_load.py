import os
import sys
import glob
import time
import uuid
import pandas as pd
import psycopg2
from psycopg2.extras import execute_values
from config import DB_CONN, EXTRACTED_DIR

# Generate a unique execution ID for this run
RUN_ID = str(uuid.uuid4())[:8]


def clean_str(val):
    if pd.isna(val) or val is None:
        return None
    s = str(val).strip()
    return s if s != "" and s.lower() != "nan" else None


def clean_num(val):
    if pd.isna(val) or val is None:
        return 0.00
    s = str(val).replace("$", "").replace(",", "").strip()
    if s.startswith("(") and s.endswith(")"):
        s = "-" + s[1:-1]
    try:
        return float(s)
    except ValueError:
        return 0.00


def clean_bool(val):
    if pd.isna(val) or val is None:
        return False
    s = str(val).strip().lower()
    return s in ["true", "1", "yes", "y", "t"]


def clean_date(val):
    if pd.isna(val) or val is None:
        return None
    s = str(val).strip()
    if not s or s.lower() == "nan":
        return None
    try:
        return pd.to_datetime(s).strftime("%Y-%m-%d %H:%M:%S")
    except Exception:
        return None


def read_csv_safely(file_path):
    """
    Safely reads CSV files with fallback parameters to handle malformed,
    unescaped quotes (EOF inside string), and corrupt multiline fields across all steps.
    """
    try:
        # Fast path with standard C engine
        return pd.read_csv(file_path, dtype=str)
    except Exception:
        # Fallback to Python parsing engine with bad line skipping
        return pd.read_csv(
            file_path,
            dtype=str,
            engine='python',
            on_bad_lines='skip',
            quotechar='"',
            doublequote=True,
            escapechar='\\'
        )


def is_file_already_ingested(cursor, file_name: str) -> bool:
    """Checks if a CSV file name has already been logged in the PostgreSQL manifest."""
    cursor.execute("SELECT 1 FROM core.ingested_files_manifest WHERE file_name = %s;", (file_name,))
    return cursor.fetchone() is not None


def record_ingested_file(cursor, conn, file_name: str):
    """Logs successfully ingested CSV file name into PostgreSQL manifest."""
    cursor.execute(
        "INSERT INTO core.ingested_files_manifest (file_name) VALUES (%s) ON CONFLICT DO NOTHING;", 
        (file_name,)
    )
    conn.commit()


def log_pipeline_audit(cursor, conn, table_name, duration_seconds, status='SUCCESS', file_name=None, error_msg=None):
    try:
        audit_sql = """
            INSERT INTO core.pipeline_audit_history (
                run_id, table_name, status, source_file_name, 
                records_processed, execution_duration, error_message, created_at
            )
            VALUES (
                %s, %s, %s, %s,
                (SELECT COUNT(*) FROM core.""" + table_name + """),
                (%s || ' seconds')::INTERVAL, 
                %s, 
                (NOW() AT TIME ZONE 'America/New_York')::timestamp
            );
        """
        cursor.execute(audit_sql, (RUN_ID, table_name, status, file_name, round(duration_seconds, 2), error_msg))
        conn.commit()
    except Exception as e:
        conn.rollback()
        print(f"    ⚠️ Failed to write audit log for {table_name}: {e}")


def export_audit_log_to_excel(cursor, output_file="pipeline_audit_history.xlsx"):
    try:
        cursor.execute("DELETE FROM core.pipeline_audit_history WHERE created_at < NOW() - INTERVAL '30 days';")
        query = """
            SELECT 
                run_id,
                table_name,
                status,
                source_file_name,
                records_processed,
                ROUND(EXTRACT(EPOCH FROM execution_duration)::numeric, 2) AS duration_seconds,
                created_at::timestamp AS run_timestamp,
                error_message
            FROM core.pipeline_audit_history
            WHERE created_at >= NOW() - INTERVAL '7 days'
            ORDER BY log_id DESC;
        """
        cursor.execute(query)
        columns = [desc[0] for desc in cursor.description]
        data = cursor.fetchall()
        
        df = pd.DataFrame(data, columns=columns)
        df.to_excel(output_file, index=False, sheet_name="Audit History")
        print(f"\n 📊 Excel audit history updated: {os.path.abspath(output_file)}")
    except Exception as e:
        print(f"\n     ⚠️ Failed to export audit log to Excel: {e}")


def filter_and_quarantine(df, required_csv_cols, table_name, source_file):
    """
    Checks the dataframe for missing required CSV columns. 
    Saves bad rows to an error log and returns only the clean data to prevent DB crashes.
    """
    for col in required_csv_cols:
        if col in df.columns:
            bad_mask = df[col].isna() | (df[col].astype(str).str.strip() == '') | (df[col].astype(str).str.lower() == 'nan')
            bad_rows = df[bad_mask]
            
            if not bad_rows.empty:
                filename = os.path.basename(source_file)
                print(f"    ⚠️ Warning: Quarantined {len(bad_rows)} rows from {filename} due to missing '{col}'")
                
                error_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'error_logs')
                os.makedirs(error_dir, exist_ok=True)
                
                quarantine_path = os.path.join(error_dir, f'quarantined_{table_name}.csv')
                
                file_exists = os.path.isfile(quarantine_path)
                bad_rows.to_csv(quarantine_path, index=False, mode='a', header=not file_exists)
                
                df = df[~bad_mask]
    return df


def run_full_etl():
    print(f"Connecting to Brightree PostgreSQL database... [Batch Run ID: {RUN_ID}]\n")
    has_errors = False

    try:
        conn = psycopg2.connect(**DB_CONN)
        cursor = conn.cursor()

        cursor.execute("CREATE SCHEMA IF NOT EXISTS core;")
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS core.pipeline_audit_history (
                log_id BIGSERIAL PRIMARY KEY,
                run_id VARCHAR(50) NOT NULL,
                table_name VARCHAR(100) NOT NULL,
                status VARCHAR(20) DEFAULT 'SUCCESS',
                source_file_name VARCHAR(255),
                records_processed BIGINT,
                execution_duration INTERVAL,
                error_message TEXT,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );

            CREATE TABLE IF NOT EXISTS core.ingested_files_manifest (
                file_id SERIAL PRIMARY KEY,
                file_name VARCHAR(255) UNIQUE NOT NULL,
                ingested_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );

            ALTER TABLE core.rx_fill_history 
                ADD COLUMN IF NOT EXISTS tech_initials VARCHAR(10),
                ADD COLUMN IF NOT EXISTS rph_initials VARCHAR(10),
                ADD COLUMN IF NOT EXISTS rx_status VARCHAR(50),
                ADD COLUMN IF NOT EXISTS changed_at TIMESTAMP;

            ALTER TABLE core.sales_orders DROP CONSTRAINT IF EXISTS sales_orders_created_by_user_fkey;
            ALTER TABLE core.sales_orders DROP CONSTRAINT IF EXISTS sales_orders_patient_id_fkey;
            ALTER TABLE core.sales_orders DROP CONSTRAINT IF EXISTS sales_orders_ordering_doctor_id_fkey;
            ALTER TABLE core.sales_orders DROP CONSTRAINT IF EXISTS sales_orders_primary_payor_id_fkey;
            ALTER TABLE core.sales_orders DROP CONSTRAINT IF EXISTS sales_orders_secondary_payor_id_fkey;
        """)
        conn.commit()
    except Exception as e:
        print(f"FATAL: Could not connect to database or initialize schema. {e}")
        sys.exit(1)

    def get_csv_paths(pattern):
        files = glob.glob(os.path.join(EXTRACTED_DIR, f"*{pattern}*.csv"))
        if not files:
            return []
        files.sort(key=os.path.getmtime)
        return files

    def get_valid_keys(table, column):
        cursor.execute(f"SELECT {column} FROM {table};")
        return set(row[0] for row in cursor.fetchall())

    def safe_remove_and_record(file_path):
        """Records file to manifest and safely deletes CSV from disk."""
        filename = os.path.basename(file_path)
        record_ingested_file(cursor, conn, filename)
        if os.path.exists(file_path):
            try:
                os.remove(file_path)
            except Exception as e:
                print(f"    ⚠️ Failed to delete {filename}: {e}")

    # 1. CORE USERS
    stage_start = time.time()
    user_files = get_csv_paths("UserList")
    if not user_files:
        print(" [1/12] Skipped Users (No CSV file found).")
        log_pipeline_audit(cursor, conn, 'users', time.time() - stage_start, status='SKIPPED', file_name='NO_FILE_FOUND')
    else:
        for user_file in user_files:
            file_name = os.path.basename(user_file)
            if is_file_already_ingested(cursor, file_name):
                print(f" [1/12] Skipping {file_name} (Already recorded in manifest).")
                safe_remove_and_record(user_file)
                continue
            if os.path.getsize(user_file) == 0:
                print(f" [1/12] Skipping 0 KB empty CSV: {file_name}")
                safe_remove_and_record(user_file)
                continue

            print(f" [1/12] Loading Users from {file_name}...")
            try:
                df = read_csv_safely(user_file)
                df.columns = df.columns.str.strip()
                df = filter_and_quarantine(df, ["UserId"], 'users', user_file)
                df = df.drop_duplicates(subset=["UserId"], keep="last")
                rows = [
                    (clean_str(r.get("UserId")), clean_str(r.get("FirstName")), clean_str(r.get("LastName")),
                     clean_str(r.get("LoginName")), clean_str(r.get("EmailAddr")), clean_str(r.get("UserGroup")))
                    for _, r in df.iterrows() if clean_str(r.get("UserId"))
                ]
                if rows:
                    sql = """
                        INSERT INTO core.users (user_id, first_name, last_name, login_name, email, user_group)
                        VALUES %s
                        ON CONFLICT (user_id) DO UPDATE SET
                            first_name = EXCLUDED.first_name, last_name = EXCLUDED.last_name,
                            email = EXCLUDED.email, user_group = EXCLUDED.user_group, updated_at = NOW();
                    """
                    execute_values(cursor, sql, rows)
                    conn.commit()
                    print(f"    ✔ Loaded {len(rows)} users.")
                safe_remove_and_record(user_file)
                log_pipeline_audit(cursor, conn, 'users', time.time() - stage_start, status='SUCCESS', file_name=file_name)
            except Exception as e:
                conn.rollback()
                has_errors = True
                print(f"    ❌ Error loading Users: {e}")
                safe_remove_and_record(user_file)
                log_pipeline_audit(cursor, conn, 'users', time.time() - stage_start, status='FAILED', file_name=file_name, error_msg=str(e))

    # 2. CORE PAYORS
    stage_start = time.time()
    payor_files = get_csv_paths("Ins_Setup")
    if not payor_files:
        print(" [2/12] Skipped Payors (No CSV file found).")
        log_pipeline_audit(cursor, conn, 'payors', time.time() - stage_start, status='SKIPPED', file_name='NO_FILE_FOUND')
    else:
        for payor_file in payor_files:
            file_name = os.path.basename(payor_file)
            if is_file_already_ingested(cursor, file_name):
                print(f" [2/12] Skipping {file_name} (Already recorded in manifest).")
                safe_remove_and_record(payor_file)
                continue
            if os.path.getsize(payor_file) == 0:
                print(f" [2/12] Skipping 0 KB empty CSV: {file_name}")
                safe_remove_and_record(payor_file)
                continue

            print(f" [2/12] Loading Payors from {file_name}...")
            try:
                df = read_csv_safely(payor_file)
                df.columns = df.columns.str.strip()
                df = filter_and_quarantine(df, ["PayorID"], 'payors', payor_file)
                df = df.drop_duplicates(subset=["PayorID"], keep="last")
                rows = [
                    (clean_str(r.get("PayorID")), clean_str(r.get("Fields_InsuranceName")), clean_str(r.get("Fields_BIN")),
                     clean_str(r.get("Fields_PCN")), clean_str(r.get("PayorPhone")), clean_str(r.get("PayorFax")), clean_str(r.get("PayorGroup")))
                    for _, r in df.iterrows() if clean_str(r.get("PayorID"))
                ]
                if rows:
                    sql = """
                        INSERT INTO core.payors (payor_id, insurance_name, bin, pcn, phone, fax, payor_group)
                        VALUES %s
                        ON CONFLICT (payor_id) DO UPDATE SET
                            insurance_name = EXCLUDED.insurance_name, bin = EXCLUDED.bin, pcn = EXCLUDED.pcn, updated_at = NOW();
                    """
                    execute_values(cursor, sql, rows)
                    conn.commit()
                    print(f"    ✔ Loaded {len(rows)} payors.")
                safe_remove_and_record(payor_file)
                log_pipeline_audit(cursor, conn, 'payors', time.time() - stage_start, status='SUCCESS', file_name=file_name)
            except Exception as e:
                conn.rollback()
                has_errors = True
                print(f"    ❌ Error loading Payors: {e}")
                safe_remove_and_record(payor_file)
                log_pipeline_audit(cursor, conn, 'payors', time.time() - stage_start, status='FAILED', file_name=file_name, error_msg=str(e))

    # 3. CORE PHYSICIANS
    stage_start = time.time()
    doc_files = get_csv_paths("PhysicianList") + get_csv_paths("DoctorswithContacts")
    if not doc_files:
        print(" [3/12] Skipped Physicians (No CSV file found).")
        log_pipeline_audit(cursor, conn, 'physicians', time.time() - stage_start, status='SKIPPED', file_name='NO_FILE_FOUND')
    else:
        for doc_file in doc_files:
            file_name = os.path.basename(doc_file)
            if is_file_already_ingested(cursor, file_name):
                print(f" [3/12] Skipping {file_name} (Already recorded in manifest).")
                safe_remove_and_record(doc_file)
                continue
            if os.path.getsize(doc_file) == 0:
                print(f" [3/12] Skipping 0 KB empty CSV: {file_name}")
                safe_remove_and_record(doc_file)
                continue

            print(f" [3/12] Loading Physicians from {file_name}...")
            try:
                df = read_csv_safely(doc_file)
                df.columns = df.columns.str.strip()
                id_col = "DoctorID" if "DoctorID" in df.columns else ("Doctor_NPI" if "Doctor_NPI" in df.columns else None)
                if id_col:
                    df = filter_and_quarantine(df, [id_col], 'physicians', doc_file)
                    df = df.drop_duplicates(subset=[id_col], keep="last")
                
                rows = []
                for _, r in df.iterrows():
                    doc_id = clean_str(r.get("DoctorID")) or clean_str(r.get("Doctor_NPI"))
                    if doc_id:
                        rows.append((
                            doc_id, clean_str(r.get("NPI") or r.get("Doctor_NPI")),
                            clean_str(r.get("FirstName") or r.get("Doctor_First Name")),
                            clean_str(r.get("LastName") or r.get("Doctor_Last Name")),
                            clean_str(r.get("Doctor_Title")), clean_str(r.get("Doctor_Group")),
                            clean_str(r.get("Doctor_Facility")), clean_str(r.get("Address1") or r.get("Doctor_Address 1")),
                            clean_str(r.get("Address2") or r.get("Doctor_Address 2")), clean_str(r.get("City") or r.get("Doctor_City")),
                            clean_str(r.get("State") or r.get("Doctor_State")), clean_str(r.get("ZipCode") or r.get("Doctor_Zip")),
                            clean_str(r.get("Phone") or r.get("Doctor_Phone")), clean_str(r.get("Fax") or r.get("Doctor_Fax")),
                            clean_str(r.get("MobilePhone") or r.get("Doctor_Mobile")), clean_str(r.get("EmailAddress") or r.get("Doctor_Email")),
                            clean_str(r.get("LicenseNo") or r.get("Doctor_License Number")), clean_str(r.get("DEAnumber") or r.get("Doctor_DEA Number")),
                            clean_str(r.get("Doctor_UPIN")), clean_bool(r.get("PECOSCertifyStatus") if "PECOSCertifyStatus" in r else False),
                            clean_str(r.get("Doctor_Taxonomy Code")), clean_str(r.get("Doctor_Lead Status"))
                        ))
                if rows:
                    sql = """
                        INSERT INTO core.physicians (
                            doctor_id, npi, first_name, last_name, title, group_name, facility_name, address_1, address_2,
                            city, state, zip_code, phone, fax, mobile_phone, email, license_no, dea_number, upin, pecos_certified, taxonomy_code, lead_status
                        ) VALUES %s
                        ON CONFLICT (doctor_id) DO UPDATE SET
                            npi = EXCLUDED.npi, first_name = EXCLUDED.first_name, last_name = EXCLUDED.last_name, updated_at = NOW();
                    """
                    execute_values(cursor, sql, rows)
                    conn.commit()
                    print(f"    ✔ Loaded {len(rows)} physicians.")
                safe_remove_and_record(doc_file)
                log_pipeline_audit(cursor, conn, 'physicians', time.time() - stage_start, status='SUCCESS', file_name=file_name)
            except Exception as e:
                conn.rollback()
                has_errors = True
                print(f"    ❌ Error loading Physicians: {e}")
                safe_remove_and_record(doc_file)
                log_pipeline_audit(cursor, conn, 'physicians', time.time() - stage_start, status='FAILED', file_name=file_name, error_msg=str(e))

    valid_payors = get_valid_keys("core.payors", "payor_id")
    valid_doctors = get_valid_keys("core.physicians", "doctor_id")
    valid_users = get_valid_keys("core.users", "user_id")

    # 4. CORE PATIENTS
    stage_start = time.time()
    patient_files = get_csv_paths("Patient_Detail")
    if not patient_files:
        print(" [4/12] Skipped Patients (No CSV file found).")
        log_pipeline_audit(cursor, conn, 'patients', time.time() - stage_start, status='SKIPPED', file_name='NO_FILE_FOUND')
    else:
        for patient_file in patient_files:
            file_name = os.path.basename(patient_file)
            if is_file_already_ingested(cursor, file_name):
                print(f" [4/12] Skipping {file_name} (Already recorded in manifest).")
                safe_remove_and_record(patient_file)
                continue
            if os.path.getsize(patient_file) == 0:
                print(f" [4/12] Skipping 0 KB empty CSV: {file_name}")
                safe_remove_and_record(patient_file)
                continue

            print(f" [4/12] Loading Patients from {file_name}...")
            try:
                df = read_csv_safely(patient_file)
                df.columns = df.columns.str.strip()
                df = filter_and_quarantine(df, ["Patient_ID"], 'patients', patient_file)
                df = df.drop_duplicates(subset=["Patient_ID"], keep="last")
                rows = []
                for _, r in df.iterrows():
                    pid = clean_str(r.get("Patient_ID"))
                    if pid:
                        pri_payor = clean_str(r.get("PrimaryInsurance_PrimaryID"))
                        sec_payor = clean_str(r.get("SecondaryInsurance_SecondaryID"))
                        pri_doc = clean_str(r.get("PrimaryDoctorID"))
                        ord_doc = clean_str(r.get("OrderingDoctorID"))

                        rows.append((
                            pid, clean_str(r.get("Patient_FirstName")) or "Unknown", clean_str(r.get("Patient_LastName")) or "Unknown",
                            clean_str(r.get("Patient_MiddlName")), clean_date(r.get("Patient_DOB")), clean_str(r.get("Patient_SSN")),
                            clean_str(r.get("Patient_Sex")), clean_str(r.get("Patient_Height")), clean_str(r.get("Patient_Weight")),
                            clean_str(r.get("Patient_Status")), clean_str(r.get("Patient_POS")), clean_str(r.get("Patient_PreferredContactType")),
                            clean_str(r.get("BillingAddress_Address1")), clean_str(r.get("BillingAddress_Address2")),
                            clean_str(r.get("BillingAddress_City")), clean_str(r.get("BillingAddress_State")), clean_str(r.get("BillingAddress_PostalCode")),
                            clean_str(r.get("BillingAddress_Phone")), clean_str(r.get("BillingAddress_EmailAddress")),
                            clean_str(r.get("DeliveryAddress_Address1")), clean_str(r.get("DeliveryAddress_Address2")),
                            clean_str(r.get("DeliveryAddress_City")), clean_str(r.get("DeliveryAddress_State")), clean_str(r.get("DeliveryAddress_PostalCode")),
                            pri_payor if pri_payor in valid_payors else None,
                            sec_payor if sec_payor in valid_payors else None,
                            pri_doc if pri_doc in valid_doctors else None,
                            ord_doc if ord_doc in valid_doctors else None,
                            clean_str(r.get("Clinical_Dx ICD-10 Code #01"))
                        ))
                if rows:
                    sql = """
                        INSERT INTO core.patients (
                            patient_id, first_name, last_name, middle_name, dob, ssn, sex, height, weight, status, pos, preferred_contact,
                            billing_address_1, billing_address_2, billing_city, billing_state, billing_zip, billing_phone, billing_email,
                            delivery_address_1, delivery_address_2, delivery_city, delivery_state, delivery_zip,
                            primary_payor_id, secondary_payor_id, primary_doctor_id, ordering_doctor_id, primary_icd10
                        ) VALUES %s
                        ON CONFLICT (patient_id) DO UPDATE SET
                            first_name = EXCLUDED.first_name, last_name = EXCLUDED.last_name, status = EXCLUDED.status, updated_at = NOW();
                    """
                    execute_values(cursor, sql, rows)
                    conn.commit()
                    print(f"    ✔ Loaded {len(rows)} patients.")
                safe_remove_and_record(patient_file)
                log_pipeline_audit(cursor, conn, 'patients', time.time() - stage_start, status='SUCCESS', file_name=file_name)
            except Exception as e:
                conn.rollback()
                has_errors = True
                print(f"    ❌ Error loading Patients: {e}")
                safe_remove_and_record(patient_file)
                log_pipeline_audit(cursor, conn, 'patients', time.time() - stage_start, status='FAILED', file_name=file_name, error_msg=str(e))

    valid_patients = get_valid_keys("core.patients", "patient_id")

    # 5. PATIENT ALLERGIES
    stage_start = time.time()
    allergy_files = get_csv_paths("PatientAllergy")
    if not allergy_files:
        print(" [5/12] Skipped Patient Allergies (No CSV file found).")
        log_pipeline_audit(cursor, conn, 'patient_allergies', time.time() - stage_start, status='SKIPPED', file_name='NO_FILE_FOUND')
    else:
        for allergy_file in allergy_files:
            file_name = os.path.basename(allergy_file)
            if is_file_already_ingested(cursor, file_name):
                print(f" [5/12] Skipping {file_name} (Already recorded in manifest).")
                safe_remove_and_record(allergy_file)
                continue
            if os.path.getsize(allergy_file) == 0:
                print(f" [5/12] Skipping 0 KB empty CSV: {file_name}")
                safe_remove_and_record(allergy_file)
                continue

            print(f" [5/12] Loading Patient Allergies from {file_name}...")
            try:
                df = read_csv_safely(allergy_file)
                df.columns = df.columns.str.strip()
                df = filter_and_quarantine(df, ["PtAllergykey", "Patient_ID"], 'patient_allergies', allergy_file)
                df = df.drop_duplicates(subset=["PtAllergykey"], keep="last")
                rows = []
                for _, r in df.iterrows():
                    akey = clean_str(r.get("PtAllergykey"))
                    pid = clean_str(r.get("Patient_ID"))
                    if akey and pid in valid_patients:
                        rows.append((akey, pid, clean_str(r.get("Descr")), clean_str(r.get("OtherDescr")), clean_date(r.get("DateIdentified"))))
                if rows:
                    sql = """
                        INSERT INTO core.patient_allergies (allergy_key, patient_id, description, other_descr, date_identified)
                        VALUES %s ON CONFLICT (allergy_key) DO NOTHING;
                    """
                    execute_values(cursor, sql, rows)
                    conn.commit()
                    print(f"    ✔ Loaded {len(rows)} patient allergies.")
                safe_remove_and_record(allergy_file)
                log_pipeline_audit(cursor, conn, 'patient_allergies', time.time() - stage_start, status='SUCCESS', file_name=file_name)
            except Exception as e:
                conn.rollback()
                has_errors = True
                print(f"    ❌ Error loading Allergies: {e}")
                safe_remove_and_record(allergy_file)
                log_pipeline_audit(cursor, conn, 'patient_allergies', time.time() - stage_start, status='FAILED', file_name=file_name, error_msg=str(e))

    # 6. PATIENT OUTCOME EVENTS
    stage_start = time.time()
    outcome_files = get_csv_paths("PatientOutcomeEvent")
    if not outcome_files:
        print(" [6/12] Skipped Patient Outcome Events (No CSV file found).")
        log_pipeline_audit(cursor, conn, 'patient_outcome_events', time.time() - stage_start, status='SKIPPED', file_name='NO_FILE_FOUND')
    else:
        for outcome_file in outcome_files:
            file_name = os.path.basename(outcome_file)
            if is_file_already_ingested(cursor, file_name):
                print(f" [6/12] Skipping {file_name} (Already recorded in manifest).")
                safe_remove_and_record(outcome_file)
                continue
            if os.path.getsize(outcome_file) == 0:
                print(f" [6/12] Skipping 0 KB empty CSV: {file_name}")
                safe_remove_and_record(outcome_file)
                continue

            print(f" [6/12] Loading Patient Outcome Events from {file_name}...")
            try:
                df = read_csv_safely(outcome_file)
                df.columns = df.columns.str.strip()
                df = filter_and_quarantine(df, ["OutcomeEvent_EventKey", "Patient_ID"], 'patient_outcome_events', outcome_file)
                df = df.drop_duplicates(subset=["OutcomeEvent_EventKey"], keep="last")
                rows = []
                for _, r in df.iterrows():
                    ekey = clean_str(r.get("OutcomeEvent_EventKey"))
                    pid = clean_str(r.get("Patient_ID"))
                    if ekey and pid in valid_patients:
                        rows.append((
                            ekey, pid, clean_str(r.get("Therapy_Name")), clean_str(r.get("Therapy_Type")),
                            clean_str(r.get("Therapy_Status")), clean_str(r.get("OutcomeEvent_EventSource")),
                            clean_str(r.get("OutcomeEvent_EventCategory")), clean_str(r.get("OutcomeEvent_EventType")),
                            clean_str(r.get("OutcomeEvent_EventStatus")), clean_date(r.get("OutcomeEvent_EventDate")),
                            clean_str(r.get("OutcomeEvent_EventComment"))
                        ))
                if rows:
                    sql = """
                        INSERT INTO core.patient_outcome_events (
                            event_key, patient_id, therapy_name, therapy_type, therapy_status, event_source,
                            event_category, event_type, event_status, event_date, comment
                        ) VALUES %s ON CONFLICT (event_key) DO NOTHING;
                    """
                    execute_values(cursor, sql, rows)
                    conn.commit()
                    print(f"    ✔ Loaded {len(rows)} outcome events.")
                safe_remove_and_record(outcome_file)
                log_pipeline_audit(cursor, conn, 'patient_outcome_events', time.time() - stage_start, status='SUCCESS', file_name=file_name)
            except Exception as e:
                conn.rollback()
                has_errors = True
                print(f"    ❌ Error loading Outcome Events: {e}")
                safe_remove_and_record(outcome_file)
                log_pipeline_audit(cursor, conn, 'patient_outcome_events', time.time() - stage_start, status='FAILED', file_name=file_name, error_msg=str(e))

    # 7. & 8. SALES ORDERS (HEADERS) AND LINE ITEMS
    stage_so_start = time.time()
    so_files = get_csv_paths("SODetails")
    if not so_files:
        print(" [7-8/12] Skipped Sales Orders & Line Items (No CSV file found).")
        log_pipeline_audit(cursor, conn, 'sales_orders', time.time() - stage_so_start, status='SKIPPED', file_name='NO_FILE_FOUND')
        log_pipeline_audit(cursor, conn, 'sales_order_items', time.time() - stage_so_start, status='SKIPPED', file_name='NO_FILE_FOUND')
    else:
        for so_file in so_files:
            file_name = os.path.basename(so_file)
            if is_file_already_ingested(cursor, file_name):
                print(f" [7-8/12] Skipping {file_name} (Already recorded in manifest).")
                safe_remove_and_record(so_file)
                continue
            if os.path.getsize(so_file) == 0:
                print(f" [7-8/12] Skipping 0 KB empty CSV: {file_name}")
                safe_remove_and_record(so_file)
                continue

            print(f" [7-8/12] Loading Sales Orders & Line Items from {file_name}...")
            try:
                df = read_csv_safely(so_file)
                df.columns = df.columns.str.strip()
                
                so_num_col = next((c for c in ["Sales Order_Number", "Sales Order Number", "SalesOrderNumber"] if c in df.columns), "Sales Order_Number")
                patient_col = next((c for c in ["Patient_ID", "Patient_Patient ID", "PatientID"] if c in df.columns), "Patient_ID")
                
                df = filter_and_quarantine(df, [so_num_col, patient_col], 'sales_orders', so_file)
                
                df_headers = df.drop_duplicates(subset=[so_num_col], keep="last")
                header_rows = []
                for _, r in df_headers.iterrows():
                    so_num = clean_str(r.get(so_num_col))
                    pid = clean_str(r.get(patient_col))
                    if so_num:
                        ord_doc = clean_str(r.get("OrderingDoctorID") or r.get("Physician_ID"))
                        user = clean_str(r.get("Sales Order_Created by") or r.get("Created By User"))
                        pri_payor = clean_str(r.get("Insurance_Pri Payor ID") or r.get("Primary Payor ID"))
                        sec_payor = clean_str(r.get("Insurance_Sec Payor ID") or r.get("Secondary Payor ID"))

                        header_rows.append((
                            so_num, pid, ord_doc, user, pri_payor, sec_payor,
                            clean_str(r.get("Sales Order_Branch Office") or r.get("Branch Office")), 
                            clean_str(r.get("Sales Order_Location") or r.get("Location")),
                            clean_str(r.get("Place of Service_POS") or r.get("POS")), 
                            clean_str(r.get("Delivery_Status") or r.get("Order Status")),
                            clean_date(r.get("Sales Order_Date Created") or r.get("Date Created")), 
                            clean_date(r.get("Delivery_Scheduled date") or r.get("Scheduled Delivery")),
                            clean_date(r.get("Delivery_Actual date") or r.get("Actual Delivery")), 
                            clean_str(r.get("Delivery_Ship By") or r.get("Ship By")),
                            clean_str(r.get("Delivery_BrightShip Carrier") or r.get("Carrier")), 
                            clean_str(r.get("TrackingNumbers") or r.get("Tracking Number")),
                            clean_str(r.get("Sales Order Diagnosis Codes_Dx ICD-10 Code #01") or r.get("ICD10_01")),
                            clean_str(r.get("Sales Order Diagnosis Codes_Dx ICD-10 Code #02") or r.get("ICD10_02")),
                            clean_str(r.get("Sales Order Diagnosis Codes_Dx ICD-10 Code #03") or r.get("ICD10_03")),
                            file_name
                        ))
                if header_rows:
                    sql_headers = """
                        INSERT INTO core.sales_orders (
                            sales_order_number, patient_id, ordering_doctor_id, created_by_user, primary_payor_id, secondary_payor_id,
                            branch_office, location, pos, order_status, date_created, scheduled_delivery, actual_delivery,
                            ship_by, carrier, tracking_number, icd10_01, icd10_02, icd10_03, source_file
                        ) VALUES %s 
                        ON CONFLICT (sales_order_number) DO UPDATE SET 
                            order_status = EXCLUDED.order_status, 
                            scheduled_delivery = EXCLUDED.scheduled_delivery,
                            actual_delivery = EXCLUDED.actual_delivery,
                            source_file = EXCLUDED.source_file,
                            updated_at = NOW();
                    """
                    execute_values(cursor, sql_headers, header_rows)
                    conn.commit()
                    print(f"    ✔ Loaded {len(header_rows)} sales order headers.")
                    log_pipeline_audit(cursor, conn, 'sales_orders', time.time() - stage_so_start, status='SUCCESS', file_name=file_name)

                valid_orders = get_valid_keys("core.sales_orders", "sales_order_number")
                
                line_rows = []
                so_nums_in_batch = set()
                item_id_col = next((c for c in ["Sales Order Detail_Item Id", "Item Id", "Item_Id"] if c in df.columns), "Sales Order Detail_Item Id")
                
                for _, r in df.iterrows():
                    so_num = clean_str(r.get(so_num_col))
                    item_id = clean_str(r.get(item_id_col))
                    if so_num in valid_orders and item_id:
                        so_nums_in_batch.add(so_num)
                        line_rows.append((
                            so_num, item_id, clean_str(r.get("Sales Order Detail_Item Name") or r.get("Item Name")),
                            clean_str(r.get("Sales Order Detail_Item Description") or r.get("Item Description")), 
                            clean_str(r.get("Sales Order Detail_Stocking UOM") or r.get("Stocking UOM")),
                            clean_str(r.get("Sales Order Detail_Proc Code") or r.get("Proc Code")), 
                            clean_str(r.get("Sales Order Detail_Modifier 1") or r.get("Modifier 1")),
                            clean_str(r.get("Sales Order Detail_Sale Type") or r.get("Sale Type")), 
                            clean_num(r.get("Sales Order Detail_Qty") or r.get("Qty")),
                            clean_num(r.get("Sales Order Detail_Bqty") or r.get("Bqty")), 
                            clean_num(r.get("Sales Order Detail_Extended Charge Amount") or r.get("Extended Charge Amount")),
                            clean_num(r.get("Sales Order Detail_Extended Allowance Amount") or r.get("Extended Allowance Amount")), 
                            clean_num(r.get("Item Location_Most Recent Cost") or r.get("Most Recent Cost")),
                            clean_date(r.get("Sales Order Detail_Original DOS") or r.get("Original DOS")), 
                            clean_date(r.get("Sales Order Detail_DOS To") or r.get("DOS To")),
                            clean_str(r.get("Sales Order Detail_Rx Number") or r.get("Rx Number")), 
                            int(clean_num(r.get("Sales Order Detail_Days Supply") or r.get("Days Supply")))
                        ))
                if line_rows:
                    cursor.execute(
                        "DELETE FROM core.sales_order_items WHERE sales_order_number IN %s;", 
                        (tuple(so_nums_in_batch),)
                    )
                    sql_lines = """
                        INSERT INTO core.sales_order_items (
                            sales_order_number, item_id, item_name, item_description, stocking_uom, proc_code, modifier_1,
                            sale_type, qty, bqty, extended_charge, extended_allowance, most_recent_cost, dos_from, dos_to, rx_number, days_supply
                        ) VALUES %s;
                    """
                    execute_values(cursor, sql_lines, line_rows)
                    conn.commit()
                    print(f"    ✔ Loaded {len(line_rows)} order line items.")
                    log_pipeline_audit(cursor, conn, 'sales_order_items', time.time() - stage_so_start, status='SUCCESS', file_name=file_name)
                
                safe_remove_and_record(so_file)
            except Exception as e:
                conn.rollback()
                has_errors = True
                print(f"    ❌ Error loading Sales Orders/Lines: {e}")
                safe_remove_and_record(so_file)
                log_pipeline_audit(cursor, conn, 'sales_orders', time.time() - stage_so_start, status='FAILED', file_name=file_name, error_msg=str(e))
                log_pipeline_audit(cursor, conn, 'sales_order_items', time.time() - stage_so_start, status='FAILED', file_name=file_name, error_msg=str(e))

    valid_orders = get_valid_keys("core.sales_orders", "sales_order_number")

    # 9. PRIOR AUTHORIZATIONS (PARs)
    stage_start = time.time()
    par_files = get_csv_paths("ParQty")
    if not par_files:
        print(" [9/12] Skipped Prior Authorizations (No CSV file found).")
        log_pipeline_audit(cursor, conn, 'prior_authorizations', time.time() - stage_start, status='SKIPPED', file_name='NO_FILE_FOUND')
    else:
        for par_file in par_files:
            file_name = os.path.basename(par_file)
            if is_file_already_ingested(cursor, file_name):
                print(f" [9/12] Skipping {file_name} (Already recorded in manifest).")
                safe_remove_and_record(par_file)
                continue
            if os.path.getsize(par_file) == 0:
                print(f" [9/12] Skipping 0 KB empty CSV: {file_name}")
                safe_remove_and_record(par_file)
                continue

            print(f" [9/12] Loading Prior Authorizations from {file_name}...")
            try:
                df = read_csv_safely(par_file)
                df.columns = df.columns.str.strip()
                df = filter_and_quarantine(df, ["PARKey", "Patient_ID"], 'prior_authorizations', par_file)
                df = df.drop_duplicates(subset=["PARKey"], keep="last")
                rows = []
                for _, r in df.iterrows():
                    pkey = clean_str(r.get("PARKey"))
                    pid = clean_str(r.get("Patient_ID"))
                    if pkey:
                        so_key = clean_str(r.get("SOKey"))
                        rows.append((
                            pkey, clean_str(r.get("PARNbr")), 
                            pid if pid in valid_patients else None,
                            so_key if so_key in valid_orders else None,
                            clean_str(r.get("PARStatus")), clean_num(r.get("Qty")), clean_num(r.get("AdjustedQty")),
                            clean_num(r.get("TotalApprovedQty")), clean_num(r.get("BillQty")), clean_num(r.get("UsedQty")),
                            clean_num(r.get("ReturnQty")), clean_date(r.get("ExpDt")), clean_date(r.get("PARInitialDt"))
                        ))
                if rows:
                    sql = """
                        INSERT INTO core.prior_authorizations (
                            par_key, par_number, patient_id, sales_order_number, par_status, qty, adjusted_qty,
                            total_approved_qty, bill_qty, used_qty, return_qty, exp_date, initial_date
                        ) VALUES %s ON CONFLICT (par_key) DO UPDATE SET par_status = EXCLUDED.par_status, updated_at = NOW();
                    """
                    execute_values(cursor, sql, rows)
                    conn.commit()
                    print(f"    ✔ Loaded {len(rows)} prior authorizations.")
                safe_remove_and_record(par_file)
                log_pipeline_audit(cursor, conn, 'prior_authorizations', time.time() - stage_start, status='SUCCESS', file_name=file_name)
            except Exception as e:
                conn.rollback()
                has_errors = True
                print(f"    ❌ Error loading PARs: {e}")
                safe_remove_and_record(par_file)
                log_pipeline_audit(cursor, conn, 'prior_authorizations', time.time() - stage_start, status='FAILED', file_name=file_name, error_msg=str(e))

    # 10. PRESCRIPTION FILL HISTORY
    stage_start = time.time()
    rx_files = get_csv_paths("RxLog") + get_csv_paths("PickUpEx")
    if not rx_files:
        print(" [10/12] Skipped Rx Fill History (No CSV file found).")
        log_pipeline_audit(cursor, conn, 'rx_fill_history', time.time() - stage_start, status='SKIPPED', file_name='NO_FILE_FOUND')
    else:
        for rx_file in rx_files:
            file_name = os.path.basename(rx_file)
            if is_file_already_ingested(cursor, file_name):
                print(f" [10/12] Skipping {file_name} (Already recorded in manifest).")
                safe_remove_and_record(rx_file)
                continue
            if os.path.getsize(rx_file) == 0:
                print(f" [10/12] Skipping 0 KB empty CSV: {file_name}")
                safe_remove_and_record(rx_file)
                continue

            print(f" [10/12] Loading Rx Fill History from {file_name}...")
            try:
                df = read_csv_safely(rx_file)
                df.columns = df.columns.str.strip()
                key_col = "RxFillHistorykey" if "RxFillHistorykey" in df.columns else "Prescription_Rx Number"
                patient_col = "Patient_Patient ID" if "Patient_Patient ID" in df.columns else "Patient_ID"
                
                df = filter_and_quarantine(df, [key_col, patient_col], 'rx_fill_history', rx_file)
                df = df.drop_duplicates(subset=[key_col], keep="last")

                rows = []
                for _, r in df.iterrows():
                    fill_key = clean_str(r.get("RxFillHistorykey")) or clean_str(r.get("Prescription_Rx Number"))
                    pid = clean_str(r.get("Patient_Patient ID") or r.get("Patient_ID"))
                    rx_num = clean_str(r.get("Prescription_Rx Number") or r.get("Rx Number"))
                    if fill_key and rx_num:
                        so_num = clean_str(r.get("Prescription_Sales Order Number") or r.get("Sales Order Number"))
                        doc_id = clean_str(r.get("PrescribingPhysiciansID") or r.get("DoctorID"))
                        rows.append((
                            fill_key, rx_num,
                            so_num if so_num in valid_orders else None, 
                            pid if pid in valid_patients else None,
                            doc_id if doc_id in valid_doctors else None,
                            clean_date(r.get("Prescription_Written Date") or r.get("Written Date")), 
                            clean_date(r.get("Prescription_Rx Filling Date") or r.get("Rx Filling Date")),
                            clean_date(r.get("Prescription_SO Confirm Date") or r.get("SO Confirm Date")), 
                            clean_str(r.get("Prescription_Drug Descr") or r.get("Drug Descr")),
                            clean_str(r.get("Prescription_NDC") or r.get("NDC")), 
                            clean_num(r.get("Prescription_Qty Dispensed") or r.get("Qty Dispensed")),
                            int(clean_num(r.get("Prescription_Days Supply") or r.get("Days Supply"))), 
                            int(clean_num(r.get("Prescription_Refills Authorized") or r.get("Refills Authorized"))),
                            int(clean_num(r.get("Prescription_Refill Number") or r.get("Refill Number"))), 
                            clean_bool(r.get("Prescription_Is Filled") or r.get("Is Filled")),
                            clean_str(r.get("Prescription_DEA Schedule") or r.get("DEA Schedule")), 
                            clean_num(r.get("Financial_Payor Pay Amt") or r.get("Payor Pay Amt")),
                            clean_num(r.get("Financial_Patient Pay Amt") or r.get("Patient Pay Amt")), 
                            clean_str(r.get("FillType")),
                            clean_str(r.get("Prescription_Tech Initials") or r.get("Tech Initials")),
                            clean_str(r.get("Prescription_RPH Initials") or r.get("RPH Initials")),
                            clean_str(r.get("Prescription_Rx Status") or r.get("Rx Status")),
                            clean_date(r.get("Changeddt") or r.get("Changed Date"))
                        ))
                if rows:
                    sql = """
                        INSERT INTO core.rx_fill_history (
                            rx_fill_key, rx_number, sales_order_number, patient_id, prescribing_doc_id, written_date,
                            filling_date, confirm_date, drug_description, ndc, qty_dispensed, days_supply, refills_authorized,
                            refill_number, is_filled, dea_schedule, payor_pay_amount, patient_pay_amount, fill_type,
                            tech_initials, rph_initials, rx_status, changed_at
                        ) VALUES %s
                        ON CONFLICT (rx_fill_key) DO UPDATE SET
                            confirm_date = COALESCE(EXCLUDED.confirm_date, core.rx_fill_history.confirm_date),
                            is_filled = COALESCE(EXCLUDED.is_filled, core.rx_fill_history.is_filled),
                            fill_type = COALESCE(EXCLUDED.fill_type, core.rx_fill_history.fill_type),
                            drug_description = COALESCE(EXCLUDED.drug_description, core.rx_fill_history.drug_description),
                            tech_initials = EXCLUDED.tech_initials,
                            rph_initials = EXCLUDED.rph_initials,
                            rx_status = EXCLUDED.rx_status,
                            changed_at = EXCLUDED.changed_at,
                            updated_at = NOW();
                    """
                    execute_values(cursor, sql, rows)
                    conn.commit()
                    print(f"    ✔ Loaded {len(rows)} rx fill records.")
                safe_remove_and_record(rx_file)
                log_pipeline_audit(cursor, conn, 'rx_fill_history', time.time() - stage_start, status='SUCCESS', file_name=file_name)
            except Exception as e:
                conn.rollback()
                has_errors = True
                print(f"    ❌ Error loading Rx History: {e}")
                safe_remove_and_record(rx_file)
                log_pipeline_audit(cursor, conn, 'rx_fill_history', time.time() - stage_start, status='FAILED', file_name=file_name, error_msg=str(e))

    # 11. NCPDP TRANSACTIONS & CLAIMS
    stage_start = time.time()
    ncpdp_files = get_csv_paths("NCPDP_Transactions")
    if not ncpdp_files:
        print(" [11/12] Skipped NCPDP Pharmacy Claims (No CSV file found).")
        log_pipeline_audit(cursor, conn, 'ncpdp_transactions', time.time() - stage_start, status='SKIPPED', file_name='NO_FILE_FOUND')
    else:
        for ncpdp_file in ncpdp_files:
            file_name = os.path.basename(ncpdp_file)
            if is_file_already_ingested(cursor, file_name):
                print(f" [11/12] Skipping {file_name} (Already recorded in manifest).")
                safe_remove_and_record(ncpdp_file)
                continue
            if os.path.getsize(ncpdp_file) == 0:
                print(f" [11/12] Skipping 0 KB empty CSV: {file_name}")
                safe_remove_and_record(ncpdp_file)
                continue

            print(f" [11/12] Loading NCPDP Pharmacy Claims from {file_name}...")
            try:
                df = read_csv_safely(ncpdp_file)
                df.columns = df.columns.str.strip()
                
                status_col = next((c for c in ["NCPDP Transaction_Transaction Status", "NCPDP Transaction_Status", "Transaction Status", "Transaction_Status", "Status"] if c in df.columns), None)
                type_col = next((c for c in ["NCPDP Transaction_Transaction Type", "NCPDP Transaction_Type", "Transaction Type", "Transaction_Type", "Type"] if c in df.columns), None)
                dt_col = next((c for c in ["NCPDP Transaction_Date and Time", "NCPDP Transaction_DateTime", "Date and Time", "Transaction_Date and Time"] if c in df.columns), None)
                rev_col = next((c for c in ["NCPDP Transaction_Was Claim Reversed", "Was Claim Reversed", "WasClaimReversed"] if c in df.columns), None)
                
                so_num_col = "Sales Order Number" if "Sales Order Number" in df.columns else "Sales Order_Number"
                patient_col = "Patient_Patient ID" if "Patient_Patient ID" in df.columns else "Patient_ID"
                
                df = filter_and_quarantine(df, [so_num_col, patient_col], 'ncpdp_transactions', ncpdp_file)
                
                rows = []
                so_nums_in_batch = set()
                
                for _, r in df.iterrows():
                    pid = clean_str(r.get(patient_col))
                    so_num = clean_str(r.get(so_num_col))
                    doc_npi = clean_str(r.get("Physician_NPI") or r.get("NPI"))
                    
                    if so_num in valid_orders:
                        so_nums_in_batch.add(so_num)
                        
                    rows.append((
                        so_num if so_num in valid_orders else None, 
                        pid if pid in valid_patients else None,
                        doc_npi if doc_npi in valid_doctors else None,
                        clean_str(r.get("Payor_Payor Name") or r.get("Payor Name")), 
                        clean_str(r.get("Item_Rx Number") or r.get("Rx Number")),
                        int(clean_num(r.get("Item_Rx Fill Number") or r.get("Rx Fill Number"))), 
                        clean_str(r.get("Item_NDC") or r.get("NDC")),
                        clean_str(r.get("Item_HCPC") or r.get("HCPC")), 
                        clean_date(r.get(dt_col) if dt_col else None),
                        clean_str(r.get(type_col) if type_col else None), 
                        clean_str(r.get(status_col) if status_col else None),
                        clean_bool(r.get(rev_col) if rev_col else False), 
                        clean_num(r.get("Payor_Ingredient Cost") or r.get("Ingredient Cost")),
                        clean_num(r.get("Payor_Dispense Fee") or r.get("Dispense Fee")), 
                        clean_num(r.get("Payor_Total Paid") or r.get("Total Paid")),
                        clean_num(r.get("Submitted Amounts_Total Submitted") or r.get("Total Submitted")), 
                        clean_num(r.get("Patient Responsibility_F5 Patient Responsibility") or r.get("Patient Responsibility")),
                        clean_num(r.get("Acquisition Cost")), 
                        clean_num(r.get("Gross Profit")), 
                        clean_num(r.get("Percent Gross Margin"))
                    ))
                if rows:
                    if so_nums_in_batch:
                        cursor.execute(
                            "DELETE FROM core.ncpdp_transactions WHERE sales_order_number IN %s;", 
                            (tuple(so_nums_in_batch),)
                        )
                    
                    sql = """
                        INSERT INTO core.ncpdp_transactions (
                            sales_order_number, patient_id, doctor_id, payor_name, rx_number, rx_fill_number, ndc, hcpc,
                            transaction_datetime, transaction_type, transaction_status, was_claim_reversed, payor_ingredient_cost,
                            payor_dispense_fee, payor_total_paid, total_submitted, patient_responsibility, acquisition_cost,
                            gross_profit, percent_gross_margin
                        ) VALUES %s;
                    """
                    execute_values(cursor, sql, rows)
                    conn.commit()
                    print(f"    ✔ Loaded {len(rows)} NCPDP claim transactions.")
                safe_remove_and_record(ncpdp_file)
                log_pipeline_audit(cursor, conn, 'ncpdp_transactions', time.time() - stage_start, status='SUCCESS', file_name=file_name)
            except Exception as e:
                conn.rollback()
                has_errors = True
                print(f"    ❌ Error loading NCPDP: {e}")
                safe_remove_and_record(ncpdp_file)
                log_pipeline_audit(cursor, conn, 'ncpdp_transactions', time.time() - stage_start, status='FAILED', file_name=file_name, error_msg=str(e))

    # 12. REFILL WORKLIST
    stage_start = time.time()
    wklst_files = get_csv_paths("RxRefill_Wklst")
    if not wklst_files:
        print(" [12/12] Skipped Refill Worklist (No CSV file found).")
        log_pipeline_audit(cursor, conn, 'rx_refill_worklist', time.time() - stage_start, status='SKIPPED', file_name='NO_FILE_FOUND')
    else:
        for wklst_file in wklst_files:
            file_name = os.path.basename(wklst_file)
            if is_file_already_ingested(cursor, file_name):
                print(f" [12/12] Skipping {file_name} (Already recorded in manifest).")
                safe_remove_and_record(wklst_file)
                continue
            if os.path.getsize(wklst_file) == 0:
                print(f" [12/12] Skipping 0 KB empty CSV: {file_name}")
                safe_remove_and_record(wklst_file)
                continue

            print(f" [12/12] Loading Refill Worklist from {file_name}...")
            try:
                df = read_csv_safely(wklst_file)
                df.columns = df.columns.str.strip()
                
                id_col = next((c for c in ["WorkListItemID", "WorkListItem_ID", "WorkListItemId", "WorkListItemKey"] if c in df.columns), df.columns[0])
                patient_col = next((c for c in ["Patient_ID", "Patient_Patient ID", "PatientID"] if c in df.columns), "Patient_ID")
                rx_col = next((c for c in ["Prescription_Rx Number", "RxNumber", "Rx Number"] if c in df.columns), "Prescription_Rx Number")
                date_col = next((c for c in ["Refill_Last Fill Date", "Last Fill Date", "LastFillDate"] if c in df.columns), "Refill_Last Fill Date")
                
                df = filter_and_quarantine(df, [id_col, patient_col], 'rx_refill_worklist', wklst_file)
                df = df.drop_duplicates(subset=[id_col], keep="last")
                
                rows = [
                    (clean_str(r.get(id_col)), clean_str(r.get(patient_col)), 
                     clean_str(r.get(rx_col)), clean_date(r.get(date_col)),
                     clean_str(r.get("Status")))
                    for _, r in df.iterrows() if clean_str(r.get(id_col))
                ]
                if rows:
                    sql = """
                        INSERT INTO core.rx_refill_worklist (worklist_item_id, patient_id, rx_number, last_fill_date, status)
                        VALUES %s
                        ON CONFLICT (worklist_item_id) DO UPDATE SET
                            status = EXCLUDED.status, updated_at = NOW();
                    """
                    execute_values(cursor, sql, rows)
                    conn.commit()
                    print(f"    ✔ Loaded {len(rows)} refill worklist items.")
                safe_remove_and_record(wklst_file)
                log_pipeline_audit(cursor, conn, 'rx_refill_worklist', time.time() - stage_start, status='SUCCESS', file_name=file_name)
            except Exception as e:
                conn.rollback()
                has_errors = True
                print(f"    ❌ Error loading Refill Worklist: {e}")
                safe_remove_and_record(wklst_file)
                log_pipeline_audit(cursor, conn, 'rx_refill_worklist', time.time() - stage_start, status='FAILED', file_name=file_name, error_msg=str(e))

    export_audit_log_to_excel(cursor, "pipeline_audit_history.xlsx")
    cursor.close()
    conn.close()

    if has_errors:
        print("\n ⚠️ BRIGHTREE DATABASE ETL COMPLETED WITH ERRORS!")
        sys.exit(1)
    else:
        print("\n FULL BRIGHTREE DATABASE ETL COMPLETED SUCCESSFULLY!")


if __name__ == "__main__":
    run_full_etl()