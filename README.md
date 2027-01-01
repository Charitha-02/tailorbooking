# TailorBooking: Cloud-Based Tailoring Appointment, Order Management, and Delivery Scheduling System Using Flask and AWS

TailorBooking is a full-stack web application built with **Python, Flask, Boto3, HTML5, CSS3, and JavaScript** for managing bespoke tailoring appointments, reusable customer measurements, stitching and alteration orders, pickup & delivery scheduling, customer feedback, escalations, and automated email notifications via **Amazon SNS**.

---

## 1. Project Overview

TailorBooking connects three primary roles in a unified cloud-native atelier platform:

- **Customers** maintain reusable measurement profiles (inches/cm), browse approved tailors and services, book stitching or alteration appointments, schedule pickup and delivery dates/slots, track live 8-stage order progress, submit reviews, and raise escalations.
- **Tailors** register their studios (subject to admin approval), manage assigned orders, inspect customer measurement snapshots & preferences, update garment progress milestones, review upcoming pickups/deliveries, and monitor client ratings.
- **Administrators** approve/reject/suspend tailor registrations, monitor and reassign bookings, manage the service catalog, moderate and reply to feedback, resolve escalations, and audit/test **Amazon SNS** notifications.

---

## 2. Problem Statement

Traditional tailoring businesses rely on manual measurement notebooks, ad-hoc phone calls for appointment changes, and opaque turnaround estimates. TailorBooking automates the end-to-end workflow—from reusable digital measurements and slot-based pickup/delivery scheduling to real-time order tracking and automated SNS confirmations—hosted on **Amazon EC2** and backed by **Amazon DynamoDB** with least-privilege **AWS IAM** instance profiles.

---

## 3. Key Features

- **Role-Based Access Control (RBAC)**: Dedicated Customer, Tailor, and Administrator portals with hashed passwords (`Werkzeug`) and session authentication.
- **Reusable Customer Measurements**: Full CRUD supporting inches/cm, garment categories, fit preferences, and notes—modeled in DynamoDB with a composite key (`user_id` PK + `measurement_id` SK).
- **Verified Tailor Directory & Approval Workflow**: Newly registered tailor studios enter `pending` status until approved by an administrator.
- **Appointment, Order & Delivery Scheduling**: Select service, tailor, consultation type (Home Visit / In-Studio / Doorstep Pickup), urgency tier, fabric notes, and pickup/delivery date windows.
- **8-Stage Live Order Progress Pipeline**: `Pending Approval` → `Pickup Scheduled` → `Measured & Cut` → `Stitching` → `Fitting / Alteration` → `Quality Check` → `Ready for Delivery` → `Delivered` (plus `Cancelled`).
- **Feedback & Escalation Management**: Ratings (1–5★) dynamically recalculate tailor averages; escalations track priority, status, and resolution notes with automated notifications.
- **Dual Runtime Architecture**:
  - **Local Demo Mode (`APP_MODE=demo`)**: Zero AWS credentials required; persists data atomically to `instance/demo_data.json` and logs simulated SNS notifications.
  - **AWS Live Mode (`APP_MODE=aws`)**: Uses Amazon DynamoDB and Amazon SNS through Boto3's default credential provider chain (IAM Instance Profile on EC2).

---

## 4. Technology Stack

| Layer | Technology |
| --- | --- |
| Backend | Python 3.14+, Flask 3.x, Werkzeug, python-dotenv, Gunicorn (EC2 Linux) |
| AWS SDK | Boto3 & Botocore (default credential provider chain) |
| Frontend | HTML5, CSS3 (responsive bespoke atelier UI), Vanilla JavaScript |
| Database | Amazon DynamoDB (AWS Mode) / Persistent JSON in `instance/demo_data.json` (Demo Mode) |
| Compute / Hosting | Amazon EC2 (Linux + systemd + Gunicorn) |
| Security & Access | AWS IAM Roles & EC2 Instance Profiles (least-privilege policy) |
| Notifications | Amazon SNS (email/event notifications) / Local simulated log in Demo Mode |

---

## 5. Project Folder Structure

```text
sample_p/
├── app.py                        # Single-file Flask backend (routes, REST APIs, DynamoDB, SNS, Local Demo Store)
├── requirements.txt              # Python dependencies
├── README.md                     # Full documentation & AWS deployment guide
├── .env.example                  # Non-secret environment variable template
├── .gitignore
├── aws/
│   ├── iam_policy.json           # Least-privilege IAM policy for DynamoDB + SNS
│   └── tailorbooking.service     # systemd unit for EC2 Gunicorn hosting
├── templates/
│   ├── base.html                 # Shared navbar, footer, mode pill, toast container
│   ├── index.html                # Landing page with live overview & AWS architecture strip
│   ├── services.html             # Filterable service catalog & approved tailors directory
│   ├── book.html                 # Multi-section appointment, measurement & delivery booking page
│   ├── login.html                # Sign-in page (with quick demo buttons in demo mode)
│   ├── register.html             # Customer & Tailor dual registration
│   ├── customer_dashboard.html   # Orders, Measurements CRUD, Feedback, Escalations, Notifications
│   ├── tailor_dashboard.html     # Assigned orders queue, measurement viewer, schedule, profile
│   └── admin_dashboard.html      # Tailor approvals, orders, escalations, feedback, catalog, SNS log
├── static/
│   ├── css/
│   │   └── style.css             # Responsive warm-luxury atelier design system
│   ├── js/
│   │   └── script.js             # Shared Fetch API wrapper, modals, tabs, progress bar, toasts
│   └── images/
│       ├── hero-atelier.jpg
│       ├── service-stitching.jpg
│       └── service-delivery.jpg
└── instance/
    └── demo_data.json            # Auto-created persistent local demo database
```

---

## 6. Application Architecture

```text
Browser (HTML5 / CSS3 / JS)
        │  REST JSON APIs (/api/*)
        ▼
Amazon EC2 — Flask Application (app.py via Gunicorn)
   ├── IAM Instance Profile (no hardcoded keys; Boto3 default chain)
   ├── APP_MODE=aws  ──► Amazon DynamoDB (8 TailorBooking tables)
   │                 ──► Amazon SNS Topic (Booking, Status, Tailor, Escalation alerts)
   └── APP_MODE=demo ──► instance/demo_data.json (atomic, thread-safe persistence)
                     ──► Local Simulated SNS Log (console + UI audit table)
```

---

## 7. Amazon DynamoDB Table Design

All tables use **On-Demand (`PAY_PER_REQUEST`)** billing and string keys:

| Env Variable | Default Table Name | Partition Key (PK) | Sort Key (SK) | Key Attributes |
| --- | --- | --- | --- | --- |
| `DDB_TABLE_USERS` | `TailorBooking_Users` | `user_id` (S) | — | `full_name`, `email`, `phone`, `role`, `city`, `address`, `password_hash`, `is_active`, `created_at` |
| `DDB_TABLE_TAILORS` | `TailorBooking_TailorProfiles` | `tailor_id` (S) | — | `studio_name`, `city`, `specialties`, `experience_years`, `base_rate`, `approval_status`, `rating_avg`, `review_count`, `completed_orders`, `availability` |
| `DDB_TABLE_SERVICES` | `TailorBooking_Services` | `service_id` (S) | — | `name`, `category`, `description`, `base_price`, `estimated_days`, `is_active`, `includes_pickup` |
| `DDB_TABLE_MEASUREMENTS` | `TailorBooking_Measurements` | `user_id` (S) | `measurement_id` (S) | `profile_name`, `garment_type`, `unit`, `chest`, `waist`, `hip`, `shoulder`, `sleeve`, `neck`, `inseam`, `outseam`, `garment_length`, `fit_preference`, `notes`, `is_default` |
| `DDB_TABLE_ORDERS` | `TailorBooking_Orders` | `order_id` (S) | — | `customer_id`, `tailor_id`, `service_id`, `measurement_snapshot`, `appointment_date`, `pickup_date`, `pickup_slot`, `delivery_date`, `delivery_slot`, `urgency`, `total_price`, `status`, `status_history` |
| `DDB_TABLE_FEEDBACK` | `TailorBooking_Feedback` | `feedback_id` (S) | — | `order_id`, `customer_id`, `tailor_id`, `rating`, `comment`, `admin_reply`, `is_visible`, `created_at` |
| `DDB_TABLE_ESCALATIONS` | `TailorBooking_Escalations` | `escalation_id` (S) | — | `order_id`, `customer_id`, `tailor_id`, `category`, `priority`, `subject`, `description`, `status`, `resolution_notes` |
| `DDB_TABLE_NOTIFICATIONS` | `TailorBooking_Notifications` | `notification_id` (S) | — | `event_type`, `recipient_email`, `subject`, `message`, `order_id`, `channel`, `status`, `message_id`, `created_at` |

### Creating the Tables

**Option A — Built-in bootstrap command in `app.py` (uses your IAM role / AWS CLI profile):**
```bash
python app.py --create-tables
```

**Option B — AWS CLI commands:**
```bash
REGION=us-east-1
for TBL in \
  "TailorBooking_Users:user_id" \
  "TailorBooking_TailorProfiles:tailor_id" \
  "TailorBooking_Services:service_id" \
  "TailorBooking_Orders:order_id" \
  "TailorBooking_Feedback:feedback_id" \
  "TailorBooking_Escalations:escalation_id" \
  "TailorBooking_Notifications:notification_id"; do
  NAME="${TBL%%:*}"; PK="${TBL##*:}"
  aws dynamodb create-table --region "$REGION" \
    --table-name "$NAME" \
    --attribute-definitions AttributeName="$PK",AttributeType=S \
    --key-schema AttributeName="$PK",KeyType=HASH \
    --billing-mode PAY_PER_REQUEST
done

aws dynamodb create-table --region "$REGION" \
  --table-name TailorBooking_Measurements \
  --attribute-definitions AttributeName=user_id,AttributeType=S AttributeName=measurement_id,AttributeType=S \
  --key-schema AttributeName=user_id,KeyType=HASH AttributeName=measurement_id,KeyType=RANGE \
  --billing-mode PAY_PER_REQUEST
```

---

## 8. IAM Role & Least-Privilege Policy Configuration

1. In the **AWS IAM Console**, create a **Policy** named `TailorBookingLeastPrivilegePolicy` using [`aws/iam_policy.json`](aws/iam_policy.json).
2. Replace `REGION` and `ACCOUNT_ID` in the ARNs with your actual AWS region and 12-digit account ID.
3. Create an **IAM Role** for **AWS Service → EC2** named `TailorBookingEC2Role`, attach `TailorBookingLeastPrivilegePolicy`.
4. Attach `TailorBookingEC2Role` as the **Instance Profile** on your EC2 instance.
5. **Never** create or hardcode long-lived AWS access keys in application code, `.env`, or frontend assets.

---

## 9. Amazon SNS Topic Configuration

1. Open **Amazon SNS → Topics → Create topic** (Type: **Standard**), name: `TailorBookingNotifications`.
2. Copy the Topic ARN (e.g., `arn:aws:sns:us-east-1:123456789012:TailorBookingNotifications`).
3. Create **Email** subscriptions for the admin / customer testing addresses and confirm each subscription via email.
4. Set `SNS_TOPIC_ARN` in your environment / `.env` file on EC2.

### Events Published to SNS
- `WELCOME_CUSTOMER` — Customer registration confirmation
- `TAILOR_REGISTRATION_PENDING` — Alerts admin when a new tailor signs up
- `TAILOR_STATUS_CHANGED` — Notifies tailor when approved, rejected, or suspended
- `ORDER_BOOKED` — Automated booking confirmation with pickup/delivery schedule & total
- `ORDER_ASSIGNED` — Notifies tailor of newly assigned/reassigned orders
- `ORDER_STATUS_UPDATED` — Live garment stage update sent to customer
- `PICKUP_DELIVERY_UPDATED` — Schedule change notification
- `ORDER_CANCELLED` — Cancellation confirmation
- `FEEDBACK_RECEIVED` — New review alert
- `ESCALATION_CREATED` / `ESCALATION_UPDATED` / `ESCALATION_RESOLVED` — Escalation lifecycle alerts
- `TEST_NOTIFICATION` — Manual verification trigger from the Admin Command Center

---

## 10. Local Installation Instructions

```powershell
# 1. Create virtual environment
python -m venv .venv

# 2. Activate virtual environment (Windows PowerShell)
.\.venv\Scripts\Activate.ps1
# (On Linux/macOS: source .venv/bin/activate)

# 3. Install dependencies
pip install -r requirements.txt
```

---

## 11. Running the Application Locally (Demo Mode)

```powershell
# Run on http://127.0.0.1:5000 (defaults to APP_MODE=demo)
python app.py
```

On first startup, `instance/demo_data.json` is automatically seeded with realistic tailoring records. All changes persist across server restarts.

### Demo Login Accounts (Local Demo Mode Only)
| Role | Email | Password |
| --- | --- | --- |
| Customer | `ananya@tailorbooking.demo` | `Customer@123` |
| Tailor (Approved) | `arjun@tailorbooking.demo` | `Tailor@123` |
| Tailor (Pending Approval) | `meera@tailorbooking.demo` | `Tailor@123` |
| Administrator | `admin@tailorbooking.demo` | `Admin@123` |

---

## 12. AWS EC2 Deployment Steps

1. Launch an **Amazon Linux 2023** (or Ubuntu 22.04+) EC2 instance (`t3.micro` or larger).
2. Configure **Security Group** inbound rules:
   - SSH (`22`) from your IP only
   - HTTP (`80`) and/or Flask app port (`5000`) from `0.0.0.0/0` (or behind Nginx reverse proxy / ALB)
3. Attach the IAM Instance Profile `TailorBookingEC2Role` to the EC2 instance.
4. SSH into the instance and deploy the app:
   ```bash
   sudo dnf install -y python3 python3-pip git
   sudo mkdir -p /opt/tailorbooking && sudo chown ec2-user:ec2-user /opt/tailorbooking
   # Copy project files into /opt/tailorbooking
   cd /opt/tailorbooking
   python3 -m venv .venv
   source .venv/bin/activate
   pip install -r requirements.txt
   cp .env.example .env
   # Edit .env: set APP_MODE=aws, AWS_REGION, SECRET_KEY, and SNS_TOPIC_ARN
   python app.py --create-tables
   ```
5. Install and start the systemd service:
   ```bash
   sudo cp aws/tailorbooking.service /etc/systemd/system/tailorbooking.service
   sudo systemctl daemon-reload
   sudo systemctl enable --now tailorbooking
   sudo systemctl status tailorbooking
   ```
6. Verify health endpoint:
   ```bash
   curl http://127.0.0.1:5000/api/health
   ```

---

## 13. Environment Variable Configuration

Only **non-secret** configuration values are placed in `.env` (see `.env.example`):

| Variable | Description | Default |
| --- | --- | --- |
| `APP_MODE` | `demo` (local JSON) or `aws` (DynamoDB + SNS) | `demo` |
| `AWS_REGION` | AWS region hosting DynamoDB & SNS | `us-east-1` |
| `DDB_TABLE_*` | Table names for each TailorBooking entity | `TailorBooking_*` |
| `SNS_TOPIC_ARN` | ARN of `TailorBookingNotifications` SNS topic | *(empty in demo)* |
| `SECRET_KEY` | Flask session signing key | auto-generated locally |
| `PORT` | HTTP server port | `5000` |

---

## 14. Testing Instructions

1. Verify `/api/health` returns `status: "ok"` and reports active datastore and SNS mode.
2. Load `/`, `/services`, `/book`, `/login`, and `/register`—confirm CSS, JS, and images load cleanly (`200 OK`).
3. Log in as Customer (`ananya@tailorbooking.demo`): add/edit/delete a measurement profile, book a new service with pickup/delivery dates, reschedule an order, submit feedback, raise an escalation, and check the Notifications inbox.
4. Log in as Tailor (`arjun@tailorbooking.demo`): open an assigned order, verify customer measurement snapshot appears, advance order status (e.g., to `Fitting / Alteration`) with a note.
5. Log in as Administrator (`admin@tailorbooking.demo`): approve `meera@tailorbooking.demo`, reassign an order, resolve Priya's escalation, add/edit a service, moderate feedback, and trigger a Test SNS Alert.
6. Restart `python app.py` and confirm all created/updated records persist in `instance/demo_data.json`.
7. *Note*: Real AWS DynamoDB/SNS calls require deploying to EC2 (or an environment with an attached IAM role) and setting `APP_MODE=aws`.
