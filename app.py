"""
TailorBooking: Cloud-Based Tailoring Appointment, Order Management,
and Delivery Scheduling System Using Flask and AWS.

Single-file Flask backend supporting:
- AWS Mode: Amazon DynamoDB (IAM Instance Profile via Boto3 default credential chain) + Amazon SNS
- Local Demo Mode: Thread-safe persistent JSON storage (instance/demo_data.json) + simulated SNS logs

Security note:
- Zero hardcoded AWS credentials.
- Environment variables are used solely for non-secret configuration (region, table names, SNS topic ARN).
"""

from __future__ import annotations

import argparse
import copy
import json
import logging
import os
import re
import secrets
import sys
import threading
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from functools import wraps
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

import boto3
from boto3.dynamodb.conditions import Key
from botocore.exceptions import BotoCoreError, ClientError, EndpointConnectionError, NoCredentialsError
from dotenv import load_dotenv
from flask import (
    Flask,
    jsonify,
    redirect,
    render_template,
    request,
    session,
    url_for,
)
from werkzeug.security import check_password_hash, generate_password_hash

# ---------------------------------------------------------------------------
# Bootstrap & Configuration
# ---------------------------------------------------------------------------

BASE_DIR = Path(__file__).resolve().parent
INSTANCE_DIR = BASE_DIR / "instance"
INSTANCE_DIR.mkdir(parents=True, exist_ok=True)
DEMO_DATA_PATH = INSTANCE_DIR / "demo_data.json"
SECRET_KEY_FILE = INSTANCE_DIR / "secret_key.txt"

load_dotenv(BASE_DIR / ".env")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("tailorbooking")

APP_MODE = os.getenv("APP_MODE", "demo").strip().lower()
if APP_MODE not in ("demo", "aws"):
    logger.warning("Invalid APP_MODE=%r; defaulting to 'demo'.", APP_MODE)
    APP_MODE = "demo"

AWS_REGION = os.getenv("AWS_REGION", os.getenv("AWS_DEFAULT_REGION", "us-east-1")).strip() or "us-east-1"
SNS_TOPIC_ARN = os.getenv("SNS_TOPIC_ARN", "").strip()

TABLE_NAMES: Dict[str, str] = {
    "users": os.getenv("DDB_TABLE_USERS", "TailorBooking_Users").strip(),
    "tailors": os.getenv("DDB_TABLE_TAILORS", "TailorBooking_TailorProfiles").strip(),
    "services": os.getenv("DDB_TABLE_SERVICES", "TailorBooking_Services").strip(),
    "measurements": os.getenv("DDB_TABLE_MEASUREMENTS", "TailorBooking_Measurements").strip(),
    "orders": os.getenv("DDB_TABLE_ORDERS", "TailorBooking_Orders").strip(),
    "feedback": os.getenv("DDB_TABLE_FEEDBACK", "TailorBooking_Feedback").strip(),
    "escalations": os.getenv("DDB_TABLE_ESCALATIONS", "TailorBooking_Escalations").strip(),
    "notifications": os.getenv("DDB_TABLE_NOTIFICATIONS", "TailorBooking_Notifications").strip(),
}

# Primary key schema per collection (Measurements uses composite PK + SK)
TABLE_KEYS: Dict[str, Tuple[str, Optional[str]]] = {
    "users": ("user_id", None),
    "tailors": ("tailor_id", None),
    "services": ("service_id", None),
    "measurements": ("user_id", "measurement_id"),
    "orders": ("order_id", None),
    "feedback": ("feedback_id", None),
    "escalations": ("escalation_id", None),
    "notifications": ("notification_id", None),
}

# Order lifecycle stages for tailoring workflows
ORDER_STATUSES: List[str] = [
    "Pending Approval",
    "Pickup Scheduled",
    "Measured & Cut",
    "Stitching",
    "Fitting / Alteration",
    "Quality Check",
    "Ready for Delivery",
    "Delivered",
    "Cancelled",
]

TAILOR_ALLOWED_STATUSES = {
    "Pickup Scheduled",
    "Measured & Cut",
    "Stitching",
    "Fitting / Alteration",
    "Quality Check",
    "Ready for Delivery",
    "Delivered",
}

ESCALATION_STATUSES = {"open", "in_review", "resolved", "closed"}
ESCALATION_PRIORITIES = {"low", "medium", "high", "urgent"}
TAILOR_APPROVAL_STATUSES = {"pending", "approved", "rejected", "suspended"}
SERVICE_CATEGORIES = [
    "Bespoke Stitching",
    "Alterations",
    "Bridal & Ethnic",
    "Suits & Blazers",
    "Shirts & Trousers",
    "Repairs & Restyling",
]
TIME_SLOTS = [
    "09:00 AM - 11:00 AM",
    "11:00 AM - 01:00 PM",
    "02:00 PM - 04:00 PM",
    "04:00 PM - 06:00 PM",
    "06:00 PM - 08:00 PM",
]
URGENCY_SURCHARGES = {
    "standard": 0.0,
    "express": 25.0,
    "rush": 55.0,
}

EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def _load_or_create_secret_key() -> str:
    env_key = os.getenv("SECRET_KEY", "").strip()
    if env_key and env_key != "replace-with-a-long-random-string-in-production":
        return env_key
    try:
        if SECRET_KEY_FILE.exists():
            stored = SECRET_KEY_FILE.read_text(encoding="utf-8").strip()
            if len(stored) >= 32:
                return stored
        generated = secrets.token_hex(32)
        SECRET_KEY_FILE.write_text(generated, encoding="utf-8")
        return generated
    except OSError:
        return secrets.token_hex(32)


app = Flask(__name__, instance_path=str(INSTANCE_DIR))
app.config["SECRET_KEY"] = _load_or_create_secret_key()
app.config["SESSION_COOKIE_HTTPONLY"] = True
app.config["SESSION_COOKIE_SAMESITE"] = "Lax"
app.config["MAX_CONTENT_LENGTH"] = 2 * 1024 * 1024  # 2 MB payload limit
app.config["TEMPLATES_AUTO_RELOAD"] = True


# ---------------------------------------------------------------------------
# Helpers: Time, IDs, Serialization, Validation
# ---------------------------------------------------------------------------

def utc_now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def date_offset(days: int) -> str:
    return (datetime.now(timezone.utc) + timedelta(days=days)).strftime("%Y-%m-%d")


def make_id(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:8].upper()}"


def sanitize_text(value: Any, max_len: int = 500) -> str:
    if value is None:
        return ""
    text = str(value).strip()
    return text[:max_len]


def to_float(value: Any, default: Optional[float] = None) -> Optional[float]:
    if value is None or value == "":
        return default
    try:
        return round(float(value), 2)
    except (TypeError, ValueError):
        return default


def to_dynamodb_safe(obj: Any) -> Any:
    """Recursively convert floats to Decimal and strip None where DynamoDB prefers clean types."""
    if isinstance(obj, float):
        return Decimal(str(round(obj, 4)))
    if isinstance(obj, dict):
        return {k: to_dynamodb_safe(v) for k, v in obj.items() if v is not None}
    if isinstance(obj, list):
        return [to_dynamodb_safe(item) for item in obj]
    return obj


def from_dynamodb_safe(obj: Any) -> Any:
    """Recursively convert Decimal back to int/float for JSON serialization."""
    if isinstance(obj, Decimal):
        if obj % 1 == 0:
            return int(obj)
        return float(obj)
    if isinstance(obj, dict):
        return {k: from_dynamodb_safe(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [from_dynamodb_safe(item) for item in obj]
    return obj


def public_user(user: Optional[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    if not user:
        return None
    return {k: v for k, v in user.items() if k != "password_hash"}


def is_valid_email(email: str) -> bool:
    return bool(email and len(email) <= 120 and EMAIL_RE.match(email))


def is_valid_date(date_str: str) -> bool:
    if not date_str or not DATE_RE.match(date_str):
        return False
    try:
        datetime.strptime(date_str, "%Y-%m-%d")
        return True
    except ValueError:
        return False


# ---------------------------------------------------------------------------
# Realistic Seed Data for Local Demo Mode (Domain: TailorBooking)
# ---------------------------------------------------------------------------

def build_seed_data() -> Dict[str, List[Dict[str, Any]]]:
    """Generate realistic TailorBooking records for local demo evaluation."""
    now = utc_now_iso()

    users = [
        {
            "user_id": "USR-ADMIN01",
            "full_name": "Kavita Deshmukh",
            "email": "admin@tailorbooking.demo",
            "phone": "+91 98201 44010",
            "role": "admin",
            "city": "Mumbai",
            "address": "Suite 402, Atelier Plaza, Bandra West, Mumbai 400050",
            "password_hash": generate_password_hash("Admin@123"),
            "is_active": True,
            "created_at": "2026-09-01T08:00:00Z",
        },
        {
            "user_id": "USR-CUST001",
            "full_name": "Ananya Sharma",
            "email": "ananya@tailorbooking.demo",
            "phone": "+91 98112 33445",
            "role": "customer",
            "city": "Mumbai",
            "address": "14B, Sea View Residency, Pali Hill, Bandra West, Mumbai 400050",
            "password_hash": generate_password_hash("Customer@123"),
            "is_active": True,
            "created_at": "2026-10-02T10:15:00Z",
        },
        {
            "user_id": "USR-CUST002",
            "full_name": "Rohan Malhotra",
            "email": "rohan@tailorbooking.demo",
            "phone": "+91 98765 22119",
            "role": "customer",
            "city": "Bengaluru",
            "address": "22, Indiranagar 12th Main, HAL 2nd Stage, Bengaluru 560038",
            "password_hash": generate_password_hash("Customer@123"),
            "is_active": True,
            "created_at": "2026-10-11T12:30:00Z",
        },
        {
            "user_id": "USR-CUST003",
            "full_name": "Priya Nair",
            "email": "priya@tailorbooking.demo",
            "phone": "+91 97450 88210",
            "role": "customer",
            "city": "New Delhi",
            "address": "C-48, Defence Colony, New Delhi 110024",
            "password_hash": generate_password_hash("Customer@123"),
            "is_active": True,
            "created_at": "2026-10-18T14:20:00Z",
        },
        {
            "user_id": "USR-TAIL001",
            "full_name": "Arjun Mehta",
            "email": "arjun@tailorbooking.demo",
            "phone": "+91 98204 77881",
            "role": "tailor",
            "city": "Mumbai",
            "address": "18, Heritage Lane, Kala Ghoda, Fort, Mumbai 400001",
            "password_hash": generate_password_hash("Tailor@123"),
            "is_active": True,
            "created_at": "2026-09-10T09:00:00Z",
        },
        {
            "user_id": "USR-TAIL002",
            "full_name": "Zoya Siddiqui",
            "email": "zoya@tailorbooking.demo",
            "phone": "+91 98451 66302",
            "role": "tailor",
            "city": "Bengaluru",
            "address": "7, Lavelle Road Courtyard, Ashok Nagar, Bengaluru 560001",
            "password_hash": generate_password_hash("Tailor@123"),
            "is_active": True,
            "created_at": "2026-09-15T11:30:00Z",
        },
        {
            "user_id": "USR-TAIL003",
            "full_name": "Vikram Rathore",
            "email": "vikram@tailorbooking.demo",
            "phone": "+91 98100 55412",
            "role": "tailor",
            "city": "New Delhi",
            "address": "M-12, Mehrauli Design Quarter, New Delhi 110030",
            "password_hash": generate_password_hash("Tailor@123"),
            "is_active": True,
            "created_at": "2026-09-20T15:00:00Z",
        },
        {
            "user_id": "USR-TAIL004",
            "full_name": "Meera Krishnan",
            "email": "meera@tailorbooking.demo",
            "phone": "+91 99002 11904",
            "role": "tailor",
            "city": "Mumbai",
            "address": "9A, Linking Road Studio, Santacruz West, Mumbai 400054",
            "password_hash": generate_password_hash("Tailor@123"),
            "is_active": True,
            "created_at": "2026-12-20T10:00:00Z",
        },
    ]

    tailors = [
        {
            "tailor_id": "USR-TAIL001",
            "user_id": "USR-TAIL001",
            "full_name": "Arjun Mehta",
            "studio_name": "Mehta Bespoke House",
            "email": "arjun@tailorbooking.demo",
            "phone": "+91 98204 77881",
            "city": "Mumbai",
            "studio_address": "18, Heritage Lane, Kala Ghoda, Fort, Mumbai 400001",
            "specialties": ["Suits & Blazers", "Bespoke Stitching", "Shirts & Trousers"],
            "experience_years": 14,
            "base_rate": 65.0,
            "bio": "Savile Row-trained master cutter specializing in canvassed two-piece and three-piece wool suits, structured blazers, and crisp cotton dress shirts.",
            "approval_status": "approved",
            "rating_avg": 4.9,
            "review_count": 2,
            "completed_orders": 142,
            "home_visit_available": True,
            "availability": "Mon–Sat, 10:00 AM – 7:30 PM",
            "updated_at": now,
        },
        {
            "tailor_id": "USR-TAIL002",
            "user_id": "USR-TAIL002",
            "full_name": "Zoya Siddiqui",
            "studio_name": "Maison Zoya Couture",
            "email": "zoya@tailorbooking.demo",
            "phone": "+91 98451 66302",
            "city": "Bengaluru",
            "studio_address": "7, Lavelle Road Courtyard, Ashok Nagar, Bengaluru 560001",
            "specialties": ["Bridal & Ethnic", "Bespoke Stitching", "Alterations"],
            "experience_years": 11,
            "base_rate": 55.0,
            "bio": "Couture dressmaker focused on bridal lehengas, silk saree blouses, hand-embroidered kurtas, and precision eveningwear tailoring.",
            "approval_status": "approved",
            "rating_avg": 4.8,
            "review_count": 1,
            "completed_orders": 118,
            "home_visit_available": True,
            "availability": "Tue–Sun, 10:30 AM – 7:00 PM",
            "updated_at": now,
        },
        {
            "tailor_id": "USR-TAIL003",
            "user_id": "USR-TAIL003",
            "full_name": "Vikram Rathore",
            "studio_name": "Rathore Atelier & Alterations",
            "email": "vikram@tailorbooking.demo",
            "phone": "+91 98100 55412",
            "city": "New Delhi",
            "studio_address": "M-12, Mehrauli Design Quarter, New Delhi 110030",
            "specialties": ["Alterations", "Repairs & Restyling", "Shirts & Trousers"],
            "experience_years": 9,
            "base_rate": 35.0,
            "bio": "Fast-turnaround precision alterations specialist for tapered trousers, sleeve adjustments, invisible mending, and vintage garment restyling.",
            "approval_status": "approved",
            "rating_avg": 4.7,
            "review_count": 1,
            "completed_orders": 204,
            "home_visit_available": False,
            "availability": "Mon–Sat, 9:30 AM – 6:30 PM",
            "updated_at": now,
        },
        {
            "tailor_id": "USR-TAIL004",
            "user_id": "USR-TAIL004",
            "full_name": "Meera Krishnan",
            "studio_name": "Loom & Needle by Meera",
            "email": "meera@tailorbooking.demo",
            "phone": "+91 99002 11904",
            "city": "Mumbai",
            "studio_address": "9A, Linking Road Studio, Santacruz West, Mumbai 400054",
            "specialties": ["Bridal & Ethnic", "Alterations"],
            "experience_years": 7,
            "base_rate": 45.0,
            "bio": "Independent boutique tailor specializing in contemporary linen co-ords, festive blouses, and sustainable garment remodeling. Pending admin verification.",
            "approval_status": "pending",
            "rating_avg": 0.0,
            "review_count": 0,
            "completed_orders": 0,
            "home_visit_available": True,
            "availability": "Mon–Fri, 10:00 AM – 6:00 PM",
            "updated_at": now,
        },
    ]

    services = [
        {
            "service_id": "SRV-SUIT01",
            "name": "Bespoke Two-Piece Suit",
            "category": "Suits & Blazers",
            "description": "Full-canvas custom tailored jacket and trousers cut to your personal measurement profile, including two fittings.",
            "base_price": 240.0,
            "estimated_days": 10,
            "is_active": True,
            "includes_pickup": True,
            "created_at": "2026-09-01T08:00:00Z",
        },
        {
            "service_id": "SRV-SHRT01",
            "name": "Custom Tailored Dress Shirt",
            "category": "Shirts & Trousers",
            "description": "Precision-cut formal or casual shirt with choice of collar spread, cuff style, monogramming, and mother-of-pearl buttons.",
            "base_price": 55.0,
            "estimated_days": 4,
            "is_active": True,
            "includes_pickup": True,
            "created_at": "2026-09-01T08:00:00Z",
        },
        {
            "service_id": "SRV-TRSR01",
            "name": "Tailored Trousers / Chinos",
            "category": "Shirts & Trousers",
            "description": "Custom-fitted pleated or flat-front trousers with adjustable side tabs and crisp hem finishing.",
            "base_price": 68.0,
            "estimated_days": 5,
            "is_active": True,
            "includes_pickup": True,
            "created_at": "2026-09-01T08:00:00Z",
        },
        {
            "service_id": "SRV-ALT01",
            "name": "Precision Suit / Jacket Alteration",
            "category": "Alterations",
            "description": "Shoulder shaping, waist suppression, sleeve shortening, and lapel balance adjustments for ready-to-wear blazers.",
            "base_price": 45.0,
            "estimated_days": 3,
            "is_active": True,
            "includes_pickup": True,
            "created_at": "2026-09-01T08:00:00Z",
        },
        {
            "service_id": "SRV-ALT02",
            "name": "Trouser Hemming & Tapering",
            "category": "Alterations",
            "description": "Clean original or blind-stitch hemming, waist take-in/let-out, and leg tapering for denim and wool trousers.",
            "base_price": 22.0,
            "estimated_days": 2,
            "is_active": True,
            "includes_pickup": True,
            "created_at": "2026-09-01T08:00:00Z",
        },
        {
            "service_id": "SRV-BRDL01",
            "name": "Bridal Blouse & Drape Couture",
            "category": "Bridal & Ethnic",
            "description": "Made-to-measure structured designer blouse with padded lining, custom neckline, and festive hook/tassel detailing.",
            "base_price": 95.0,
            "estimated_days": 7,
            "is_active": True,
            "includes_pickup": True,
            "created_at": "2026-09-01T08:00:00Z",
        },
        {
            "service_id": "SRV-KRT01",
            "name": "Bespoke Kurta & Bandhgala Set",
            "category": "Bridal & Ethnic",
            "description": "Hand-finished festive kurta, Nehru jacket, or bandhgala crafted with breathable silk or linen linings.",
            "base_price": 135.0,
            "estimated_days": 8,
            "is_active": True,
            "includes_pickup": True,
            "created_at": "2026-09-01T08:00:00Z",
        },
        {
            "service_id": "SRV-RPR01",
            "name": "Invisible Mending & Zipper Restyling",
            "category": "Repairs & Restyling",
            "description": "Delicate fabric reweaving, brass zipper replacement, torn lining repair, and heirloom garment modernization.",
            "base_price": 30.0,
            "estimated_days": 3,
            "is_active": True,
            "includes_pickup": True,
            "created_at": "2026-09-01T08:00:00Z",
        },
    ]

    measurements = [
        {
            "user_id": "USR-CUST001",
            "measurement_id": "MSR-AN001",
            "profile_name": "Everyday Silk Blouse & Kurta",
            "garment_type": "Traditional / Ethnic",
            "unit": "inches",
            "chest": 35.5,
            "waist": 29.0,
            "hip": 38.5,
            "shoulder": 14.5,
            "sleeve": 17.5,
            "neck": 13.5,
            "inseam": 0.0,
            "outseam": 0.0,
            "garment_length": 40.0,
            "fit_preference": "Tailored Fit",
            "notes": "Prefer 0.5 in ease around armhole; boat neck or soft sweetheart neckline.",
            "is_default": True,
            "updated_at": "2026-12-10T09:30:00Z",
        },
        {
            "user_id": "USR-CUST001",
            "measurement_id": "MSR-AN002",
            "profile_name": "Formal Blazer & Trousers",
            "garment_type": "Suit / Blazer",
            "unit": "inches",
            "chest": 36.0,
            "waist": 29.5,
            "hip": 39.0,
            "shoulder": 15.0,
            "sleeve": 23.0,
            "neck": 13.5,
            "inseam": 29.5,
            "outseam": 39.5,
            "garment_length": 25.5,
            "fit_preference": "Slim Fit",
            "notes": "High-waisted straight trousers with slight break.",
            "is_default": False,
            "updated_at": "2026-12-15T11:20:00Z",
        },
        {
            "user_id": "USR-CUST002",
            "measurement_id": "MSR-RH001",
            "profile_name": "Executive Bespoke Suit",
            "garment_type": "Suit / Blazer",
            "unit": "inches",
            "chest": 40.5,
            "waist": 33.5,
            "hip": 40.0,
            "shoulder": 18.0,
            "sleeve": 25.0,
            "neck": 15.5,
            "inseam": 31.0,
            "outseam": 41.5,
            "garment_length": 29.5,
            "fit_preference": "Tailored Fit",
            "notes": "Slightly sloped right shoulder; notch lapel preferred with double vent.",
            "is_default": True,
            "updated_at": "2026-11-28T16:10:00Z",
        },
        {
            "user_id": "USR-CUST003",
            "measurement_id": "MSR-PR001",
            "profile_name": "Festive Anarkali & Suit",
            "garment_type": "Traditional / Ethnic",
            "unit": "inches",
            "chest": 34.0,
            "waist": 27.5,
            "hip": 37.0,
            "shoulder": 14.0,
            "sleeve": 21.5,
            "neck": 13.0,
            "inseam": 0.0,
            "outseam": 0.0,
            "garment_length": 44.0,
            "fit_preference": "Relaxed Fit",
            "notes": "Side zip closure preferred with pure cotton lining.",
            "is_default": True,
            "updated_at": "2026-12-05T13:00:00Z",
        },
    ]

    orders = [
        {
            "order_id": "TB-2027-1001",
            "customer_id": "USR-CUST001",
            "customer_name": "Ananya Sharma",
            "customer_email": "ananya@tailorbooking.demo",
            "customer_phone": "+91 98112 33445",
            "tailor_id": "USR-TAIL001",
            "tailor_name": "Arjun Mehta",
            "studio_name": "Mehta Bespoke House",
            "service_id": "SRV-SUIT01",
            "service_name": "Bespoke Two-Piece Suit",
            "service_category": "Suits & Blazers",
            "measurement_id": "MSR-AN002",
            "measurement_snapshot": copy.deepcopy(measurements[1]),
            "appointment_type": "Home Measurement Visit",
            "appointment_date": date_offset(-4),
            "appointment_slot": "11:00 AM - 01:00 PM",
            "pickup_date": date_offset(-3),
            "pickup_slot": "11:00 AM - 01:00 PM",
            "pickup_address": "14B, Sea View Residency, Pali Hill, Bandra West, Mumbai 400050",
            "delivery_date": date_offset(6),
            "delivery_slot": "04:00 PM - 06:00 PM",
            "delivery_address": "14B, Sea View Residency, Pali Hill, Bandra West, Mumbai 400050",
            "fabric_source": "Customer-Provided Wool",
            "fabric_notes": "Charcoal herringbone Italian wool (3.5 meters) with ivory Bemberg lining.",
            "preferences": "Single-breasted, two brass-toned horn buttons, functional cuff buttonholes.",
            "urgency": "standard",
            "base_price": 240.0,
            "surcharge": 0.0,
            "total_price": 240.0,
            "status": "Stitching",
            "tailor_notes": "Canvas basted and lapels shaped. Ready for mid-week fitting check.",
            "status_history": [
                {"status": "Pending Approval", "note": "Booking received and queued.", "actor": "Ananya Sharma", "timestamp": "2026-12-27T09:10:00Z"},
                {"status": "Pickup Scheduled", "note": "Fabric pickup confirmed with courier.", "actor": "Arjun Mehta", "timestamp": "2026-12-28T10:30:00Z"},
                {"status": "Measured & Cut", "note": "Chalked pattern verified against Slim Fit profile.", "actor": "Arjun Mehta", "timestamp": "2026-12-29T16:40:00Z"},
                {"status": "Stitching", "note": "Main jacket construction in progress.", "actor": "Arjun Mehta", "timestamp": "2026-12-31T12:15:00Z"},
            ],
            "created_at": "2026-12-27T09:10:00Z",
            "updated_at": now,
        },
        {
            "order_id": "TB-2027-1002",
            "customer_id": "USR-CUST001",
            "customer_name": "Ananya Sharma",
            "customer_email": "ananya@tailorbooking.demo",
            "customer_phone": "+91 98112 33445",
            "tailor_id": "USR-TAIL002",
            "tailor_name": "Zoya Siddiqui",
            "studio_name": "Maison Zoya Couture",
            "service_id": "SRV-BRDL01",
            "service_name": "Bridal Blouse & Drape Couture",
            "service_category": "Bridal & Ethnic",
            "measurement_id": "MSR-AN001",
            "measurement_snapshot": copy.deepcopy(measurements[0]),
            "appointment_type": "In-Studio Consultation",
            "appointment_date": date_offset(-12),
            "appointment_slot": "02:00 PM - 04:00 PM",
            "pickup_date": date_offset(-11),
            "pickup_slot": "02:00 PM - 04:00 PM",
            "pickup_address": "14B, Sea View Residency, Pali Hill, Bandra West, Mumbai 400050",
            "delivery_date": date_offset(-2),
            "delivery_slot": "06:00 PM - 08:00 PM",
            "delivery_address": "14B, Sea View Residency, Pali Hill, Bandra West, Mumbai 400050",
            "fabric_source": "Studio Sourced Fabric",
            "fabric_notes": "Raw Banarasi silk in champagne gold with subtle zari border.",
            "preferences": "Elbow sleeves with piped trim and handmade silk tassels at back tie.",
            "urgency": "express",
            "base_price": 95.0,
            "surcharge": 25.0,
            "total_price": 120.0,
            "status": "Delivered",
            "tailor_notes": "Steam-pressed and packed in breathable cotton garment bag. Delivered on schedule.",
            "status_history": [
                {"status": "Pending Approval", "note": "Express couture request submitted.", "actor": "Ananya Sharma", "timestamp": "2026-12-19T11:00:00Z"},
                {"status": "Stitching", "note": "Embroidery edging and padded cups added.", "actor": "Zoya Siddiqui", "timestamp": "2026-12-23T14:20:00Z"},
                {"status": "Quality Check", "note": "Seam tension and tassel alignment inspected.", "actor": "Zoya Siddiqui", "timestamp": "2026-12-28T17:10:00Z"},
                {"status": "Delivered", "note": "Handed over to customer at residence.", "actor": "Zoya Siddiqui", "timestamp": "2026-12-30T18:20:00Z"},
            ],
            "created_at": "2026-12-19T11:00:00Z",
            "updated_at": "2026-12-30T18:20:00Z",
        },
        {
            "order_id": "TB-2027-1003",
            "customer_id": "USR-CUST002",
            "customer_name": "Rohan Malhotra",
            "customer_email": "rohan@tailorbooking.demo",
            "customer_phone": "+91 98765 22119",
            "tailor_id": "USR-TAIL001",
            "tailor_name": "Arjun Mehta",
            "studio_name": "Mehta Bespoke House",
            "service_id": "SRV-SHRT01",
            "service_name": "Custom Tailored Dress Shirt",
            "service_category": "Shirts & Trousers",
            "measurement_id": "MSR-RH001",
            "measurement_snapshot": copy.deepcopy(measurements[2]),
            "appointment_type": "In-Studio Consultation",
            "appointment_date": date_offset(1),
            "appointment_slot": "09:00 AM - 11:00 AM",
            "pickup_date": date_offset(1),
            "pickup_slot": "09:00 AM - 11:00 AM",
            "pickup_address": "22, Indiranagar 12th Main, HAL 2nd Stage, Bengaluru 560038",
            "delivery_date": date_offset(5),
            "delivery_slot": "04:00 PM - 06:00 PM",
            "delivery_address": "22, Indiranagar 12th Main, HAL 2nd Stage, Bengaluru 560038",
            "fabric_source": "Studio Sourced Fabric",
            "fabric_notes": "Two-ply Egyptian cotton poplin in crisp sky blue and ivory.",
            "preferences": "Semi-spread collar, French cuffs, initials 'R.M.' on left cuff.",
            "urgency": "standard",
            "base_price": 55.0,
            "surcharge": 0.0,
            "total_price": 55.0,
            "status": "Pickup Scheduled",
            "tailor_notes": "Swatch kit prepared for morning consultation.",
            "status_history": [
                {"status": "Pending Approval", "note": "Shirt appointment booked.", "actor": "Rohan Malhotra", "timestamp": "2026-12-30T15:00:00Z"},
                {"status": "Pickup Scheduled", "note": "Assigned to Mehta Bespoke House.", "actor": "Kavita Deshmukh", "timestamp": "2026-12-31T09:40:00Z"},
            ],
            "created_at": "2026-12-30T15:00:00Z",
            "updated_at": "2026-12-31T09:40:00Z",
        },
        {
            "order_id": "TB-2027-1004",
            "customer_id": "USR-CUST002",
            "customer_name": "Rohan Malhotra",
            "customer_email": "rohan@tailorbooking.demo",
            "customer_phone": "+91 98765 22119",
            "tailor_id": "USR-TAIL003",
            "tailor_name": "Vikram Rathore",
            "studio_name": "Rathore Atelier & Alterations",
            "service_id": "SRV-ALT01",
            "service_name": "Precision Suit / Jacket Alteration",
            "service_category": "Alterations",
            "measurement_id": "MSR-RH001",
            "measurement_snapshot": copy.deepcopy(measurements[2]),
            "appointment_type": "Doorstep Pickup Only",
            "appointment_date": date_offset(-3),
            "appointment_slot": "04:00 PM - 06:00 PM",
            "pickup_date": date_offset(-3),
            "pickup_slot": "04:00 PM - 06:00 PM",
            "pickup_address": "22, Indiranagar 12th Main, HAL 2nd Stage, Bengaluru 560038",
            "delivery_date": date_offset(1),
            "delivery_slot": "11:00 AM - 01:00 PM",
            "delivery_address": "22, Indiranagar 12th Main, HAL 2nd Stage, Bengaluru 560038",
            "fabric_source": "Existing Garment",
            "fabric_notes": "Navy wool blazer — shorten sleeves by 0.75 in and suppress waist slightly.",
            "preferences": "Keep original button spacing intact.",
            "urgency": "rush",
            "base_price": 45.0,
            "surcharge": 55.0,
            "total_price": 100.0,
            "status": "Ready for Delivery",
            "tailor_notes": "Alteration completed, pressed, and inspected. Waiting for morning delivery slot.",
            "status_history": [
                {"status": "Pending Approval", "note": "Rush alteration booked.", "actor": "Rohan Malhotra", "timestamp": "2026-12-28T12:00:00Z"},
                {"status": "Fitting / Alteration", "note": "Sleeve cuff adjusted cleanly from shoulder.", "actor": "Vikram Rathore", "timestamp": "2026-12-30T11:30:00Z"},
                {"status": "Ready for Delivery", "note": "Garment packaged for courier dispatch.", "actor": "Vikram Rathore", "timestamp": "2026-12-31T18:05:00Z"},
            ],
            "created_at": "2026-12-28T12:00:00Z",
            "updated_at": "2026-12-31T18:05:00Z",
        },
        {
            "order_id": "TB-2027-1005",
            "customer_id": "USR-CUST003",
            "customer_name": "Priya Nair",
            "customer_email": "priya@tailorbooking.demo",
            "customer_phone": "+91 97450 88210",
            "tailor_id": "USR-TAIL002",
            "tailor_name": "Zoya Siddiqui",
            "studio_name": "Maison Zoya Couture",
            "service_id": "SRV-KRT01",
            "service_name": "Bespoke Kurta & Bandhgala Set",
            "service_category": "Bridal & Ethnic",
            "measurement_id": "MSR-PR001",
            "measurement_snapshot": copy.deepcopy(measurements[3]),
            "appointment_type": "Home Measurement Visit",
            "appointment_date": date_offset(-6),
            "appointment_slot": "02:00 PM - 04:00 PM",
            "pickup_date": date_offset(-5),
            "pickup_slot": "02:00 PM - 04:00 PM",
            "pickup_address": "C-48, Defence Colony, New Delhi 110024",
            "delivery_date": date_offset(3),
            "delivery_slot": "02:00 PM - 04:00 PM",
            "delivery_address": "C-48, Defence Colony, New Delhi 110024",
            "fabric_source": "Customer-Provided Silk",
            "fabric_notes": "Deep sage chanderi silk with antique gold edging.",
            "preferences": "Concealed side zip, mandarin collar, breathable mulmul cotton lining.",
            "urgency": "standard",
            "base_price": 135.0,
            "surcharge": 0.0,
            "total_price": 135.0,
            "status": "Fitting / Alteration",
            "tailor_notes": "Minor shoulder ease requested during virtual preview.",
            "status_history": [
                {"status": "Pending Approval", "note": "Festive kurta booked.", "actor": "Priya Nair", "timestamp": "2026-12-24T10:15:00Z"},
                {"status": "Measured & Cut", "note": "Fabric pressed and cut on grain.", "actor": "Zoya Siddiqui", "timestamp": "2026-12-26T13:00:00Z"},
                {"status": "Fitting / Alteration", "note": "Adjusting side seam slightly for relaxed drape.", "actor": "Zoya Siddiqui", "timestamp": "2026-12-30T16:00:00Z"},
            ],
            "created_at": "2026-12-24T10:15:00Z",
            "updated_at": "2026-12-30T16:00:00Z",
        },
        {
            "order_id": "TB-2027-1006",
            "customer_id": "USR-CUST003",
            "customer_name": "Priya Nair",
            "customer_email": "priya@tailorbooking.demo",
            "customer_phone": "+91 97450 88210",
            "tailor_id": "USR-TAIL003",
            "tailor_name": "Vikram Rathore",
            "studio_name": "Rathore Atelier & Alterations",
            "service_id": "SRV-ALT02",
            "service_name": "Trouser Hemming & Tapering",
            "service_category": "Alterations",
            "measurement_id": "MSR-PR001",
            "measurement_snapshot": None,
            "appointment_type": "Doorstep Pickup Only",
            "appointment_date": date_offset(2),
            "appointment_slot": "11:00 AM - 01:00 PM",
            "pickup_date": date_offset(2),
            "pickup_slot": "11:00 AM - 01:00 PM",
            "pickup_address": "C-48, Defence Colony, New Delhi 110024",
            "delivery_date": date_offset(4),
            "delivery_slot": "04:00 PM - 06:00 PM",
            "delivery_address": "C-48, Defence Colony, New Delhi 110024",
            "fabric_source": "Existing Garment",
            "fabric_notes": "Two pairs of linen wide-leg trousers — raise hem by 1.5 inches.",
            "preferences": "Blind stitch invisible hem.",
            "urgency": "standard",
            "base_price": 22.0,
            "surcharge": 0.0,
            "total_price": 22.0,
            "status": "Pending Approval",
            "tailor_notes": "",
            "status_history": [
                {"status": "Pending Approval", "note": "Awaiting tailor confirmation and pickup assignment.", "actor": "Priya Nair", "timestamp": now},
            ],
            "created_at": now,
            "updated_at": now,
        },
    ]

    feedback = [
        {
            "feedback_id": "FDB-9001",
            "order_id": "TB-2027-1002",
            "customer_id": "USR-CUST001",
            "customer_name": "Ananya Sharma",
            "tailor_id": "USR-TAIL002",
            "tailor_name": "Zoya Siddiqui",
            "service_name": "Bridal Blouse & Drape Couture",
            "rating": 5,
            "comment": "Absolutely exquisite finish on my Banarasi silk blouse. The doorstep pickup and timely delivery made wedding prep completely stress-free.",
            "admin_reply": "Thank you for trusting TailorBooking and Maison Zoya Couture!",
            "is_visible": True,
            "created_at": "2026-12-31T09:00:00Z",
        },
        {
            "feedback_id": "FDB-9002",
            "order_id": "TB-2027-1001",
            "customer_id": "USR-CUST001",
            "customer_name": "Ananya Sharma",
            "tailor_id": "USR-TAIL001",
            "tailor_name": "Arjun Mehta",
            "service_name": "Bespoke Two-Piece Suit",
            "rating": 5,
            "comment": "Arjun's home measurement session was meticulous. Loving the live progress updates at every stitching milestone.",
            "admin_reply": "",
            "is_visible": True,
            "created_at": "2026-12-31T14:20:00Z",
        },
        {
            "feedback_id": "FDB-9003",
            "order_id": "TB-2027-1004",
            "customer_id": "USR-CUST002",
            "customer_name": "Rohan Malhotra",
            "tailor_id": "USR-TAIL003",
            "tailor_name": "Vikram Rathore",
            "service_name": "Precision Suit / Jacket Alteration",
            "rating": 5,
            "comment": "Fastest rush blazer alteration I have experienced. Ready ahead of my conference flight.",
            "admin_reply": "",
            "is_visible": True,
            "created_at": "2026-12-31T19:00:00Z",
        },
    ]

    escalations = [
        {
            "escalation_id": "ESC-4001",
            "order_id": "TB-2027-1005",
            "customer_id": "USR-CUST003",
            "customer_name": "Priya Nair",
            "customer_email": "priya@tailorbooking.demo",
            "tailor_id": "USR-TAIL002",
            "tailor_name": "Zoya Siddiqui",
            "category": "Delivery Reschedule",
            "priority": "medium",
            "subject": "Request to shift delivery slot to evening",
            "description": "I will be traveling until 5:30 PM on the scheduled delivery date. Could we move delivery to 06:00 PM - 08:00 PM?",
            "status": "in_review",
            "resolution_notes": "Coordinating evening courier slot with Maison Zoya Couture.",
            "created_at": "2026-12-30T19:15:00Z",
            "updated_at": "2026-12-31T10:00:00Z",
        },
        {
            "escalation_id": "ESC-4002",
            "order_id": "TB-2027-1004",
            "customer_id": "USR-CUST002",
            "customer_name": "Rohan Malhotra",
            "customer_email": "rohan@tailorbooking.demo",
            "tailor_id": "USR-TAIL003",
            "tailor_name": "Vikram Rathore",
            "category": "Pickup Timing",
            "priority": "low",
            "subject": "Doorstep pickup arrived 20 minutes late",
            "description": "Quality of alteration looks promising, but would appreciate an SMS heads-up when pickup runs slightly behind.",
            "status": "resolved",
            "resolution_notes": "Apologized and credited priority handling. Automated SNS pickup reminders enabled.",
            "created_at": "2026-12-28T17:45:00Z",
            "updated_at": "2026-12-29T09:30:00Z",
        },
    ]

    notifications = [
        {
            "notification_id": "NTF-7001",
            "event_type": "ORDER_BOOKED",
            "recipient_email": "ananya@tailorbooking.demo",
            "subject": "Booking Confirmed: TB-2027-1001 — Bespoke Two-Piece Suit",
            "message": "Your appointment with Mehta Bespoke House is confirmed. Scheduled delivery: " + date_offset(6) + ".",
            "order_id": "TB-2027-1001",
            "channel": "LOCAL_SIMULATED",
            "status": "SIMULATED",
            "message_id": "sim-sns-7001",
            "created_at": "2026-12-27T09:10:05Z",
        },
        {
            "notification_id": "NTF-7002",
            "event_type": "ORDER_STATUS_UPDATED",
            "recipient_email": "ananya@tailorbooking.demo",
            "subject": "Order Update: TB-2027-1001 is now Stitching",
            "message": "Arjun Mehta updated your order status to Stitching: Canvas basted and lapels shaped.",
            "order_id": "TB-2027-1001",
            "channel": "LOCAL_SIMULATED",
            "status": "SIMULATED",
            "message_id": "sim-sns-7002",
            "created_at": "2026-12-31T12:15:10Z",
        },
        {
            "notification_id": "NTF-7003",
            "event_type": "ORDER_STATUS_UPDATED",
            "recipient_email": "rohan@tailorbooking.demo",
            "subject": "Ready for Delivery: TB-2027-1004 — Precision Suit / Jacket Alteration",
            "message": "Your navy wool blazer alteration is complete and scheduled for delivery tomorrow morning.",
            "order_id": "TB-2027-1004",
            "channel": "LOCAL_SIMULATED",
            "status": "SIMULATED",
            "message_id": "sim-sns-7003",
            "created_at": "2026-12-31T18:05:12Z",
        },
        {
            "notification_id": "NTF-7004",
            "event_type": "TAILOR_REGISTRATION_PENDING",
            "recipient_email": "admin@tailorbooking.demo",
            "subject": "New Tailor Approval Required: Meera Krishnan",
            "message": "Loom & Needle by Meera (Mumbai) registered and awaits administrator approval.",
            "order_id": "",
            "channel": "LOCAL_SIMULATED",
            "status": "SIMULATED",
            "message_id": "sim-sns-7004",
            "created_at": "2026-12-20T10:00:08Z",
        },
    ]

    return {
        "users": users,
        "tailors": tailors,
        "services": services,
        "measurements": measurements,
        "orders": orders,
        "feedback": feedback,
        "escalations": escalations,
        "notifications": notifications,
    }


# ---------------------------------------------------------------------------
# Data Layer Abstraction (Clean Separation: Local Demo vs Amazon DynamoDB)
# ---------------------------------------------------------------------------

class DataStoreError(Exception):
    """Raised when the backing datastore encounters an operational error."""
    def __init__(self, message: str, status_code: int = 500):
        super().__init__(message)
        self.status_code = status_code


class LocalJsonStore:
    """Thread-safe persistent JSON datastore stored under instance/demo_data.json."""

    mode = "demo"

    def __init__(self, path: Path):
        self.path = path
        self._lock = threading.RLock()
        self._ensure_initialized()

    def _ensure_initialized(self) -> None:
        with self._lock:
            if not self.path.exists() or self.path.stat().st_size == 0:
                seed = build_seed_data()
                self._write_raw(seed)
                logger.info("Initialized local demo datastore at %s", self.path)
            else:
                # Guarantee all expected collections exist
                data = self._read_raw()
                changed = False
                for col in TABLE_KEYS:
                    if col not in data or not isinstance(data[col], list):
                        data[col] = []
                        changed = True
                if changed:
                    self._write_raw(data)

    def _read_raw(self) -> Dict[str, List[Dict[str, Any]]]:
        try:
            with self.path.open("r", encoding="utf-8") as fh:
                return json.load(fh)
        except json.JSONDecodeError as exc:
            logger.error("Corrupt demo_data.json detected (%s); restoring seed data.", exc)
            seed = build_seed_data()
            self._write_raw(seed)
            return seed
        except OSError as exc:
            raise DataStoreError(f"Unable to read local datastore: {exc}", 500) from exc

    def _write_raw(self, data: Dict[str, List[Dict[str, Any]]]) -> None:
        tmp_path = self.path.with_suffix(".tmp")
        try:
            with tmp_path.open("w", encoding="utf-8") as fh:
                json.dump(data, fh, indent=2, ensure_ascii=False)
            os.replace(tmp_path, self.path)
        except OSError as exc:
            if tmp_path.exists():
                tmp_path.unlink(missing_ok=True)
            raise DataStoreError(f"Unable to write local datastore: {exc}", 500) from exc

    def list_items(self, collection: str, pk_value: Optional[str] = None) -> List[Dict[str, Any]]:
        pk_name, _ = TABLE_KEYS[collection]
        with self._lock:
            items = self._read_raw().get(collection, [])
            if pk_value is not None:
                items = [item for item in items if item.get(pk_name) == pk_value]
            return copy.deepcopy(items)

    def get_item(self, collection: str, pk_value: str, sk_value: Optional[str] = None) -> Optional[Dict[str, Any]]:
        pk_name, sk_name = TABLE_KEYS[collection]
        with self._lock:
            for item in self._read_raw().get(collection, []):
                if item.get(pk_name) == pk_value and (sk_name is None or item.get(sk_name) == sk_value):
                    return copy.deepcopy(item)
        return None

    def put_item(self, collection: str, item: Dict[str, Any]) -> Dict[str, Any]:
        pk_name, sk_name = TABLE_KEYS[collection]
        with self._lock:
            data = self._read_raw()
            rows = data.setdefault(collection, [])
            pk_val = item.get(pk_name)
            sk_val = item.get(sk_name) if sk_name else None
            replaced = False
            for idx, existing in enumerate(rows):
                if existing.get(pk_name) == pk_val and (sk_name is None or existing.get(sk_name) == sk_val):
                    rows[idx] = copy.deepcopy(item)
                    replaced = True
                    break
            if not replaced:
                rows.append(copy.deepcopy(item))
            self._write_raw(data)
            return copy.deepcopy(item)

    def delete_item(self, collection: str, pk_value: str, sk_value: Optional[str] = None) -> bool:
        pk_name, sk_name = TABLE_KEYS[collection]
        with self._lock:
            data = self._read_raw()
            rows = data.get(collection, [])
            new_rows = [
                item for item in rows
                if not (item.get(pk_name) == pk_value and (sk_name is None or item.get(sk_name) == sk_value))
            ]
            if len(new_rows) == len(rows):
                return False
            data[collection] = new_rows
            self._write_raw(data)
            return True

    def health_check(self) -> Dict[str, Any]:
        return {
            "backend": "Local JSON Demo Store",
            "mode": "demo",
            "path": str(self.path.relative_to(BASE_DIR)),
            "status": "ok",
            "aws_connected": False,
        }


class DynamoDBStore:
    """
    Amazon DynamoDB datastore using Boto3's default credential provider chain.
    On EC2, credentials are automatically resolved via the attached IAM Instance Profile.
    """

    mode = "aws"

    def __init__(self, region: str, table_names: Dict[str, str]):
        self.region = region
        self.table_names = table_names
        # Default credential chain — never pass hardcoded keys
        self._resource = boto3.resource("dynamodb", region_name=self.region)
        self._client = boto3.client("dynamodb", region_name=self.region)

    def _table(self, collection: str):
        return self._resource.Table(self.table_names[collection])

    @staticmethod
    def _translate_error(exc: Exception, action: str) -> DataStoreError:
        if isinstance(exc, NoCredentialsError):
            return DataStoreError(
                "AWS credentials unavailable. Attach an IAM Instance Profile to EC2 or run in APP_MODE=demo.",
                503,
            )
        if isinstance(exc, EndpointConnectionError):
            return DataStoreError(
                f"Unable to reach Amazon DynamoDB endpoint during {action}. Check network and AWS_REGION.",
                503,
            )
        if isinstance(exc, ClientError):
            code = exc.response.get("Error", {}).get("Code", "ClientError")
            msg = exc.response.get("Error", {}).get("Message", str(exc))
            if code in ("AccessDenied", "AccessDeniedException", "UnauthorizedOperation"):
                return DataStoreError(
                    f"IAM permission denied for DynamoDB {action} ({code}). Verify aws/iam_policy.json.",
                    502,
                )
            if code == "ResourceNotFoundException":
                return DataStoreError(
                    f"DynamoDB table missing for {action}. Create tables using README instructions or `python app.py --create-tables`.",
                    503,
                )
            return DataStoreError(f"DynamoDB error ({code}) during {action}: {msg}", 502)
        if isinstance(exc, BotoCoreError):
            return DataStoreError(f"AWS SDK error during {action}: {exc}", 502)
        return DataStoreError(f"Unexpected datastore error during {action}: {exc}", 500)

    def list_items(self, collection: str, pk_value: Optional[str] = None) -> List[Dict[str, Any]]:
        pk_name, _ = TABLE_KEYS[collection]
        table = self._table(collection)
        items: List[Dict[str, Any]] = []
        try:
            if pk_value is not None:
                kwargs: Dict[str, Any] = {
                    "KeyConditionExpression": Key(pk_name).eq(pk_value)
                }
                while True:
                    resp = table.query(**kwargs)
                    items.extend(resp.get("Items", []))
                    last_key = resp.get("LastEvaluatedKey")
                    if not last_key:
                        break
                    kwargs["ExclusiveStartKey"] = last_key
            else:
                kwargs = {}
                while True:
                    resp = table.scan(**kwargs)
                    items.extend(resp.get("Items", []))
                    last_key = resp.get("LastEvaluatedKey")
                    if not last_key:
                        break
                    kwargs["ExclusiveStartKey"] = last_key
            return from_dynamodb_safe(items)
        except Exception as exc:
            raise self._translate_error(exc, f"list {collection}") from exc

    def get_item(self, collection: str, pk_value: str, sk_value: Optional[str] = None) -> Optional[Dict[str, Any]]:
        pk_name, sk_name = TABLE_KEYS[collection]
        key: Dict[str, Any] = {pk_name: pk_value}
        if sk_name:
            key[sk_name] = sk_value
        try:
            resp = self._table(collection).get_item(Key=key)
            item = resp.get("Item")
            return from_dynamodb_safe(item) if item else None
        except Exception as exc:
            raise self._translate_error(exc, f"get {collection}") from exc

    def put_item(self, collection: str, item: Dict[str, Any]) -> Dict[str, Any]:
        safe_item = to_dynamodb_safe(item)
        try:
            self._table(collection).put_item(Item=safe_item)
            return copy.deepcopy(item)
        except Exception as exc:
            raise self._translate_error(exc, f"put {collection}") from exc

    def delete_item(self, collection: str, pk_value: str, sk_value: Optional[str] = None) -> bool:
        pk_name, sk_name = TABLE_KEYS[collection]
        key: Dict[str, Any] = {pk_name: pk_value}
        if sk_name:
            key[sk_name] = sk_value
        try:
            resp = self._table(collection).delete_item(Key=key, ReturnValues="ALL_OLD")
            return bool(resp.get("Attributes"))
        except Exception as exc:
            raise self._translate_error(exc, f"delete {collection}") from exc

    def health_check(self) -> Dict[str, Any]:
        status = "ok"
        detail = "Connected via IAM default credential chain"
        try:
            self._client.describe_table(TableName=self.table_names["users"])
        except Exception as exc:
            status = "degraded"
            detail = self._translate_error(exc, "health_check").args[0]
        return {
            "backend": "Amazon DynamoDB",
            "mode": "aws",
            "region": self.region,
            "tables": self.table_names,
            "status": status,
            "detail": detail,
            "aws_connected": status == "ok",
        }


def create_store() -> LocalJsonStore | DynamoDBStore:
    if APP_MODE == "aws":
        logger.info("Starting TailorBooking in AWS mode (region=%s).", AWS_REGION)
        return DynamoDBStore(AWS_REGION, TABLE_NAMES)
    logger.info("Starting TailorBooking in LOCAL DEMO mode (storage=%s).", DEMO_DATA_PATH)
    return LocalJsonStore(DEMO_DATA_PATH)


store = create_store()


# ---------------------------------------------------------------------------
# Notification Service (Amazon SNS in AWS Mode / Local Simulation in Demo Mode)
# ---------------------------------------------------------------------------

class NotificationService:
    def __init__(self, mode: str, region: str, topic_arn: str):
        self.mode = mode
        self.region = region
        self.topic_arn = topic_arn
        self._sns_client = None
        if self.mode == "aws" and self.topic_arn:
            try:
                self._sns_client = boto3.client("sns", region_name=self.region)
            except Exception as exc:
                logger.warning("Could not initialize SNS client: %s", exc)

    def send(
        self,
        event_type: str,
        recipient_email: str,
        subject: str,
        message: str,
        order_id: str = "",
    ) -> Dict[str, Any]:
        record: Dict[str, Any] = {
            "notification_id": make_id("NTF"),
            "event_type": event_type,
            "recipient_email": recipient_email or "notifications@tailorbooking.demo",
            "subject": subject[:100],
            "message": message,
            "order_id": order_id,
            "channel": "LOCAL_SIMULATED",
            "status": "SIMULATED",
            "message_id": f"sim-sns-{uuid.uuid4().hex[:10]}",
            "created_at": utc_now_iso(),
        }

        if self.mode == "aws" and self._sns_client and self.topic_arn:
            try:
                resp = self._sns_client.publish(
                    TopicArn=self.topic_arn,
                    Subject=record["subject"],
                    Message=(
                        f"{message}\n\n"
                        f"Event: {event_type}\n"
                        f"Recipient: {record['recipient_email']}\n"
                        + (f"Order ID: {order_id}\n" if order_id else "")
                        + f"Timestamp: {record['created_at']}\n"
                        f"— TailorBooking Cloud Atelier"
                    ),
                    MessageAttributes={
                        "event_type": {"DataType": "String", "StringValue": event_type},
                        "recipient_email": {"DataType": "String", "StringValue": record["recipient_email"]},
                        "order_id": {"DataType": "String", "StringValue": order_id or "N/A"},
                    },
                )
                record["channel"] = "AMAZON_SNS"
                record["status"] = "PUBLISHED"
                record["message_id"] = resp.get("MessageId", "")
                logger.info("SNS notification published: event=%s msg_id=%s", event_type, record["message_id"])
            except (ClientError, NoCredentialsError, BotoCoreError) as exc:
                record["channel"] = "AMAZON_SNS"
                record["status"] = "FAILED"
                record["error"] = str(exc)
                logger.error("SNS publish failed for event=%s: %s", event_type, exc)
        else:
            logger.info(
                "[SIMULATED SNS] event=%s | to=%s | subject=%s | order=%s",
                event_type,
                record["recipient_email"],
                record["subject"],
                order_id or "-",
            )

        try:
            store.put_item("notifications", record)
        except DataStoreError as exc:
            logger.warning("Failed to persist notification log: %s", exc)
        return record


notifier = NotificationService(APP_MODE, AWS_REGION, SNS_TOPIC_ARN)


# ---------------------------------------------------------------------------
# Auth & Authorization Helpers
# ---------------------------------------------------------------------------

def get_current_user() -> Optional[Dict[str, Any]]:
    uid = session.get("user_id")
    if not uid:
        return None
    try:
        user = store.get_item("users", uid)
    except DataStoreError:
        return None
    if not user or not user.get("is_active", True):
        session.clear()
        return None
    return user


def find_user_by_email(email: str) -> Optional[Dict[str, Any]]:
    normalized = email.strip().lower()
    for user in store.list_items("users"):
        if user.get("email", "").strip().lower() == normalized:
            return user
    return None


def login_required_api(fn: Callable) -> Callable:
    @wraps(fn)
    def wrapper(*args, **kwargs):
        user = get_current_user()
        if not user:
            return jsonify({"error": "Authentication required. Please sign in."}), 401
        return fn(user, *args, **kwargs)
    return wrapper


def role_required_api(*roles: str) -> Callable:
    def decorator(fn: Callable) -> Callable:
        @wraps(fn)
        def wrapper(*args, **kwargs):
            user = get_current_user()
            if not user:
                return jsonify({"error": "Authentication required. Please sign in."}), 401
            if user.get("role") not in roles:
                return jsonify({"error": "You do not have permission to perform this action."}), 403
            return fn(user, *args, **kwargs)
        return wrapper
    return decorator


def dashboard_url_for(role: str) -> str:
    if role == "admin":
        return url_for("admin_dashboard_page")
    if role == "tailor":
        return url_for("tailor_dashboard_page")
    return url_for("customer_dashboard_page")


def recompute_tailor_rating(tailor_id: str) -> None:
    if not tailor_id:
        return
    tailor = store.get_item("tailors", tailor_id)
    if not tailor:
        return
    reviews = [
        f for f in store.list_items("feedback")
        if f.get("tailor_id") == tailor_id and f.get("is_visible", True)
    ]
    if reviews:
        avg = round(sum(float(r.get("rating", 0)) for r in reviews) / len(reviews), 2)
    else:
        avg = 0.0
    delivered = sum(
        1 for o in store.list_items("orders")
        if o.get("tailor_id") == tailor_id and o.get("status") == "Delivered"
    )
    tailor["rating_avg"] = avg
    tailor["review_count"] = len(reviews)
    tailor["completed_orders"] = max(int(tailor.get("completed_orders", 0)), delivered)
    tailor["updated_at"] = utc_now_iso()
    store.put_item("tailors", tailor)


# ---------------------------------------------------------------------------
# Template Context & Error Handlers
# ---------------------------------------------------------------------------

@app.context_processor
def inject_globals() -> Dict[str, Any]:
    user = get_current_user()
    return {
        "current_user": public_user(user),
        "app_mode": APP_MODE,
        "aws_region": AWS_REGION,
        "service_categories": SERVICE_CATEGORIES,
        "order_statuses": ORDER_STATUSES,
        "time_slots": TIME_SLOTS,
        "current_year": datetime.now().year,
    }


@app.errorhandler(DataStoreError)
def handle_datastore_error(exc: DataStoreError):
    if request.path.startswith("/api/"):
        return jsonify({"error": str(exc)}), exc.status_code
    return render_template("index.html", startup_error=str(exc)), exc.status_code


@app.errorhandler(404)
def handle_not_found(exc):
    if request.path.startswith("/api/"):
        return jsonify({"error": "Requested resource not found."}), 404
    return redirect(url_for("index_page"))


@app.errorhandler(413)
def handle_payload_too_large(exc):
    return jsonify({"error": "Request payload is too large (max 2 MB)."}), 413


@app.errorhandler(500)
def handle_internal_error(exc):
    logger.exception("Unhandled server error: %s", exc)
    if request.path.startswith("/api/"):
        return jsonify({"error": "An unexpected server error occurred."}), 500
    return render_template("index.html", startup_error="An unexpected error occurred."), 500


# ---------------------------------------------------------------------------
# Frontend Page Routes
# ---------------------------------------------------------------------------

@app.route("/")
def index_page():
    return render_template("index.html")


@app.route("/services")
def services_page():
    return render_template("services.html")


@app.route("/book")
def book_page():
    return render_template("book.html")


@app.route("/login")
def login_page():
    user = get_current_user()
    if user:
        return redirect(dashboard_url_for(user["role"]))
    return render_template("login.html")


@app.route("/register")
def register_page():
    user = get_current_user()
    if user:
        return redirect(dashboard_url_for(user["role"]))
    return render_template("register.html")


@app.route("/dashboard")
def dashboard_redirect():
    user = get_current_user()
    if not user:
        return redirect(url_for("login_page"))
    return redirect(dashboard_url_for(user["role"]))


@app.route("/customer/dashboard")
def customer_dashboard_page():
    user = get_current_user()
    if not user:
        return redirect(url_for("login_page", next=request.path))
    if user["role"] != "customer":
        return redirect(dashboard_url_for(user["role"]))
    return render_template("customer_dashboard.html")


@app.route("/tailor/dashboard")
def tailor_dashboard_page():
    user = get_current_user()
    if not user:
        return redirect(url_for("login_page", next=request.path))
    if user["role"] != "tailor":
        return redirect(dashboard_url_for(user["role"]))
    return render_template("tailor_dashboard.html")


@app.route("/admin/dashboard")
def admin_dashboard_page():
    user = get_current_user()
    if not user:
        return redirect(url_for("login_page", next=request.path))
    if user["role"] != "admin":
        return redirect(dashboard_url_for(user["role"]))
    return render_template("admin_dashboard.html")


@app.route("/logout")
def logout_redirect():
    session.clear()
    return redirect(url_for("index_page"))


# ---------------------------------------------------------------------------
# System & Public Overview APIs
# ---------------------------------------------------------------------------

@app.route("/api/health", methods=["GET"])
def api_health():
    db_status = store.health_check()
    return jsonify({
        "status": "ok" if db_status.get("status") == "ok" else "degraded",
        "application": "TailorBooking",
        "mode": APP_MODE,
        "database": db_status,
        "sns": {
            "mode": "aws" if (APP_MODE == "aws" and SNS_TOPIC_ARN) else "simulated",
            "topic_configured": bool(SNS_TOPIC_ARN),
            "region": AWS_REGION,
        },
        "timestamp": utc_now_iso(),
    })


@app.route("/api/overview", methods=["GET"])
def api_overview():
    services = [s for s in store.list_items("services") if s.get("is_active", True)]
    tailors = [t for t in store.list_items("tailors") if t.get("approval_status") == "approved"]
    orders = store.list_items("orders")
    feedback = [f for f in store.list_items("feedback") if f.get("is_visible", True)]
    feedback.sort(key=lambda x: x.get("created_at", ""), reverse=True)
    tailors.sort(key=lambda x: (float(x.get("rating_avg", 0)), int(x.get("completed_orders", 0))), reverse=True)

    delivered_count = sum(1 for o in orders if o.get("status") == "Delivered")
    avg_rating = (
        round(sum(float(f.get("rating", 0)) for f in feedback) / len(feedback), 1)
        if feedback else 4.9
    )
    return jsonify({
        "stats": {
            "approved_tailors": len(tailors),
            "active_services": len(services),
            "total_orders": len(orders),
            "delivered_orders": delivered_count,
            "avg_rating": avg_rating,
            "customer_count": sum(1 for u in store.list_items("users") if u.get("role") == "customer"),
        },
        "featured_tailors": tailors[:3],
        "featured_services": services[:6],
        "testimonials": feedback[:3],
        "mode": APP_MODE,
    })


# ---------------------------------------------------------------------------
# Authentication & User Profile APIs
# ---------------------------------------------------------------------------

@app.route("/api/auth/me", methods=["GET"])
def api_auth_me():
    user = get_current_user()
    if not user:
        return jsonify({"authenticated": False, "user": None}), 200
    payload = public_user(user)
    tailor_profile = None
    if user["role"] == "tailor":
        tailor_profile = store.get_item("tailors", user["user_id"])
    return jsonify({
        "authenticated": True,
        "user": payload,
        "tailor_profile": tailor_profile,
        "mode": APP_MODE,
    })


@app.route("/api/auth/register", methods=["POST"])
def api_auth_register():
    data = request.get_json(silent=True) or {}
    full_name = sanitize_text(data.get("full_name"), 80)
    email = sanitize_text(data.get("email"), 120).lower()
    phone = sanitize_text(data.get("phone"), 30)
    city = sanitize_text(data.get("city"), 60)
    address = sanitize_text(data.get("address"), 240)
    password = str(data.get("password") or "")
    role = sanitize_text(data.get("role") or "customer", 20).lower()

    if role not in ("customer", "tailor"):
        return jsonify({"error": "Self-registration is permitted for customer or tailor accounts only."}), 400
    if len(full_name) < 2:
        return jsonify({"error": "Please enter your full name."}), 400
    if not is_valid_email(email):
        return jsonify({"error": "Please provide a valid email address."}), 400
    if len(password) < 6:
        return jsonify({"error": "Password must be at least 6 characters long."}), 400
    if find_user_by_email(email):
        return jsonify({"error": "An account with this email already exists."}), 409

    user_id = make_id("USR-CUST" if role == "customer" else "USR-TAIL")
    now = utc_now_iso()
    user_record = {
        "user_id": user_id,
        "full_name": full_name,
        "email": email,
        "phone": phone,
        "role": role,
        "city": city,
        "address": address,
        "password_hash": generate_password_hash(password),
        "is_active": True,
        "created_at": now,
    }
    store.put_item("users", user_record)

    tailor_profile = None
    if role == "tailor":
        studio_name = sanitize_text(data.get("studio_name"), 100) or f"{full_name} Atelier"
        specialties_raw = data.get("specialties")
        if isinstance(specialties_raw, str):
            specialties = [s.strip() for s in specialties_raw.split(",") if s.strip()]
        elif isinstance(specialties_raw, list):
            specialties = [sanitize_text(s, 50) for s in specialties_raw if sanitize_text(s, 50)]
        else:
            specialties = ["Bespoke Stitching", "Alterations"]
        exp_years = max(0, int(to_float(data.get("experience_years"), 1) or 1))
        base_rate = max(10.0, to_float(data.get("base_rate"), 40.0) or 40.0)
        tailor_profile = {
            "tailor_id": user_id,
            "user_id": user_id,
            "full_name": full_name,
            "studio_name": studio_name,
            "email": email,
            "phone": phone,
            "city": city or "Mumbai",
            "studio_address": address or "Studio address pending update",
            "specialties": specialties or ["Bespoke Stitching"],
            "experience_years": exp_years,
            "base_rate": base_rate,
            "bio": sanitize_text(data.get("bio"), 400) or "Independent tailor registered on TailorBooking.",
            "approval_status": "pending",
            "rating_avg": 0.0,
            "review_count": 0,
            "completed_orders": 0,
            "home_visit_available": bool(data.get("home_visit_available", True)),
            "availability": sanitize_text(data.get("availability"), 100) or "Mon–Sat, 10:00 AM – 6:30 PM",
            "updated_at": now,
        }
        store.put_item("tailors", tailor_profile)
        notifier.send(
            event_type="TAILOR_REGISTRATION_PENDING",
            recipient_email="admin@tailorbooking.demo",
            subject=f"New Tailor Approval Required: {full_name}",
            message=f"{studio_name} ({city or 'Location TBD'}) registered and awaits administrator approval.",
        )
    else:
        notifier.send(
            event_type="WELCOME_CUSTOMER",
            recipient_email=email,
            subject="Welcome to TailorBooking",
            message=f"Hi {full_name}, your TailorBooking account is ready. Save your measurements and book your first appointment anytime.",
        )

    session["user_id"] = user_id
    session["role"] = role
    return jsonify({
        "message": (
            "Registration successful! Your tailor profile is pending administrator approval."
            if role == "tailor"
            else "Registration successful! Welcome to TailorBooking."
        ),
        "user": public_user(user_record),
        "tailor_profile": tailor_profile,
        "redirect": dashboard_url_for(role),
    }), 201


@app.route("/api/auth/login", methods=["POST"])
def api_auth_login():
    data = request.get_json(silent=True) or {}
    email = sanitize_text(data.get("email"), 120).lower()
    password = str(data.get("password") or "")
    if not email or not password:
        return jsonify({"error": "Email and password are required."}), 400

    user = find_user_by_email(email)
    if not user or not check_password_hash(user.get("password_hash", ""), password):
        return jsonify({"error": "Invalid email or password."}), 401
    if not user.get("is_active", True):
        return jsonify({"error": "This account has been deactivated. Contact an administrator."}), 403

    session["user_id"] = user["user_id"]
    session["role"] = user["role"]
    return jsonify({
        "message": f"Welcome back, {user['full_name']}!",
        "user": public_user(user),
        "redirect": dashboard_url_for(user["role"]),
    })


@app.route("/api/auth/logout", methods=["POST"])
def api_auth_logout():
    session.clear()
    return jsonify({"message": "Signed out successfully."})


@app.route("/api/profile", methods=["PUT"])
@login_required_api
def api_update_profile(user: Dict[str, Any]):
    data = request.get_json(silent=True) or {}
    full_name = sanitize_text(data.get("full_name"), 80)
    if full_name:
        user["full_name"] = full_name
    if "phone" in data:
        user["phone"] = sanitize_text(data.get("phone"), 30)
    if "city" in data:
        user["city"] = sanitize_text(data.get("city"), 60)
    if "address" in data:
        user["address"] = sanitize_text(data.get("address"), 240)
    store.put_item("users", user)

    if user["role"] == "tailor":
        tp = store.get_item("tailors", user["user_id"])
        if tp:
            tp["full_name"] = user["full_name"]
            tp["phone"] = user.get("phone", tp.get("phone", ""))
            tp["city"] = user.get("city", tp.get("city", ""))
            tp["updated_at"] = utc_now_iso()
            store.put_item("tailors", tp)

    return jsonify({"message": "Profile updated successfully.", "user": public_user(user)})


# ---------------------------------------------------------------------------
# Services Catalog APIs (Public Read, Admin CRUD)
# ---------------------------------------------------------------------------

@app.route("/api/services", methods=["GET"])
def api_list_services():
    category = sanitize_text(request.args.get("category"), 60)
    include_inactive = request.args.get("all") == "1"
    user = get_current_user()
    if include_inactive and (not user or user.get("role") != "admin"):
        include_inactive = False

    services = store.list_items("services")
    if not include_inactive:
        services = [s for s in services if s.get("is_active", True)]
    if category and category.lower() != "all":
        services = [s for s in services if s.get("category", "").lower() == category.lower()]
    services.sort(key=lambda s: (s.get("category", ""), float(s.get("base_price", 0))))
    return jsonify({"services": services})


@app.route("/api/services", methods=["POST"])
@role_required_api("admin")
def api_create_service(user: Dict[str, Any]):
    data = request.get_json(silent=True) or {}
    name = sanitize_text(data.get("name"), 100)
    category = sanitize_text(data.get("category"), 60)
    description = sanitize_text(data.get("description"), 400)
    base_price = to_float(data.get("base_price"))
    est_days = to_float(data.get("estimated_days"), 3)

    if len(name) < 3:
        return jsonify({"error": "Service name must be at least 3 characters."}), 400
    if category not in SERVICE_CATEGORIES:
        category = SERVICE_CATEGORIES[0]
    if base_price is None or base_price <= 0:
        return jsonify({"error": "Base price must be greater than zero."}), 400

    record = {
        "service_id": make_id("SRV"),
        "name": name,
        "category": category,
        "description": description or "Custom tailoring service managed via TailorBooking.",
        "base_price": base_price,
        "estimated_days": max(1, int(est_days or 3)),
        "is_active": bool(data.get("is_active", True)),
        "includes_pickup": bool(data.get("includes_pickup", True)),
        "created_at": utc_now_iso(),
    }
    store.put_item("services", record)
    return jsonify({"message": "Service added to catalog.", "service": record}), 201


@app.route("/api/services/<service_id>", methods=["PUT"])
@role_required_api("admin")
def api_update_service(user: Dict[str, Any], service_id: str):
    existing = store.get_item("services", service_id)
    if not existing:
        return jsonify({"error": "Service not found."}), 404
    data = request.get_json(silent=True) or {}
    if "name" in data and sanitize_text(data["name"], 100):
        existing["name"] = sanitize_text(data["name"], 100)
    if "category" in data and data["category"] in SERVICE_CATEGORIES:
        existing["category"] = data["category"]
    if "description" in data:
        existing["description"] = sanitize_text(data["description"], 400)
    if "base_price" in data:
        bp = to_float(data["base_price"])
        if bp is None or bp <= 0:
            return jsonify({"error": "Base price must be positive."}), 400
        existing["base_price"] = bp
    if "estimated_days" in data:
        existing["estimated_days"] = max(1, int(to_float(data["estimated_days"], 3) or 3))
    if "is_active" in data:
        existing["is_active"] = bool(data["is_active"])
    if "includes_pickup" in data:
        existing["includes_pickup"] = bool(data["includes_pickup"])
    store.put_item("services", existing)
    return jsonify({"message": "Service updated.", "service": existing})


@app.route("/api/services/<service_id>", methods=["DELETE"])
@role_required_api("admin")
def api_delete_service(user: Dict[str, Any], service_id: str):
    deleted = store.delete_item("services", service_id)
    if not deleted:
        return jsonify({"error": "Service not found."}), 404
    return jsonify({"message": "Service removed from catalog."})


# ---------------------------------------------------------------------------
# Tailor Directory & Profile Management APIs
# ---------------------------------------------------------------------------

@app.route("/api/tailors", methods=["GET"])
def api_list_tailors():
    city = sanitize_text(request.args.get("city"), 60).lower()
    specialty = sanitize_text(request.args.get("specialty"), 60).lower()
    status_filter = sanitize_text(request.args.get("status"), 20).lower()
    user = get_current_user()
    is_admin = bool(user and user.get("role") == "admin")

    tailors = store.list_items("tailors")
    if not is_admin:
        tailors = [t for t in tailors if t.get("approval_status") == "approved"]
    elif status_filter and status_filter != "all":
        tailors = [t for t in tailors if t.get("approval_status") == status_filter]

    if city and city != "all":
        tailors = [t for t in tailors if t.get("city", "").lower() == city]
    if specialty and specialty != "all":
        tailors = [
            t for t in tailors
            if any(specialty in s.lower() for s in t.get("specialties", []))
        ]

    tailors.sort(key=lambda t: (t.get("approval_status") != "pending", -float(t.get("rating_avg", 0))))
    return jsonify({"tailors": tailors})


@app.route("/api/tailors/<tailor_id>", methods=["GET"])
def api_get_tailor(tailor_id: str):
    tailor = store.get_item("tailors", tailor_id)
    if not tailor:
        return jsonify({"error": "Tailor profile not found."}), 404
    user = get_current_user()
    if tailor.get("approval_status") != "approved" and (
        not user or (user.get("role") != "admin" and user.get("user_id") != tailor_id)
    ):
        return jsonify({"error": "Tailor profile is not publicly available."}), 403
    reviews = [
        f for f in store.list_items("feedback")
        if f.get("tailor_id") == tailor_id and f.get("is_visible", True)
    ]
    return jsonify({"tailor": tailor, "reviews": reviews})


@app.route("/api/tailors/profile", methods=["PUT"])
@role_required_api("tailor")
def api_update_tailor_profile(user: Dict[str, Any]):
    tailor = store.get_item("tailors", user["user_id"])
    if not tailor:
        return jsonify({"error": "Tailor profile record not found."}), 404
    data = request.get_json(silent=True) or {}
    if "studio_name" in data and sanitize_text(data["studio_name"], 100):
        tailor["studio_name"] = sanitize_text(data["studio_name"], 100)
    if "city" in data:
        tailor["city"] = sanitize_text(data["city"], 60)
    if "studio_address" in data:
        tailor["studio_address"] = sanitize_text(data["studio_address"], 240)
    if "bio" in data:
        tailor["bio"] = sanitize_text(data["bio"], 500)
    if "availability" in data:
        tailor["availability"] = sanitize_text(data["availability"], 120)
    if "experience_years" in data:
        tailor["experience_years"] = max(0, int(to_float(data["experience_years"], 0) or 0))
    if "base_rate" in data:
        br = to_float(data["base_rate"])
        if br is not None and br > 0:
            tailor["base_rate"] = br
    if "home_visit_available" in data:
        tailor["home_visit_available"] = bool(data["home_visit_available"])
    if "specialties" in data:
        raw = data["specialties"]
        if isinstance(raw, str):
            tailor["specialties"] = [s.strip() for s in raw.split(",") if s.strip()]
        elif isinstance(raw, list):
            tailor["specialties"] = [sanitize_text(s, 50) for s in raw if sanitize_text(s, 50)]
    tailor["updated_at"] = utc_now_iso()
    store.put_item("tailors", tailor)
    return jsonify({"message": "Studio profile updated successfully.", "tailor": tailor})


@app.route("/api/admin/tailors/<tailor_id>/status", methods=["PUT"])
@role_required_api("admin")
def api_admin_tailor_status(user: Dict[str, Any], tailor_id: str):
    tailor = store.get_item("tailors", tailor_id)
    if not tailor:
        return jsonify({"error": "Tailor not found."}), 404
    data = request.get_json(silent=True) or {}
    new_status = sanitize_text(data.get("approval_status"), 20).lower()
    note = sanitize_text(data.get("note"), 240)
    if new_status not in TAILOR_APPROVAL_STATUSES:
        return jsonify({"error": f"Invalid status. Choose from: {', '.join(sorted(TAILOR_APPROVAL_STATUSES))}."}), 400
    tailor["approval_status"] = new_status
    tailor["admin_note"] = note
    tailor["updated_at"] = utc_now_iso()
    store.put_item("tailors", tailor)

    notifier.send(
        event_type="TAILOR_STATUS_CHANGED",
        recipient_email=tailor.get("email", ""),
        subject=f"Tailor Application Status: {new_status.title()}",
        message=(
            f"Hello {tailor.get('full_name')}, your studio '{tailor.get('studio_name')}' "
            f"status has been updated to '{new_status.upper()}'."
            + (f" Note: {note}" if note else "")
        ),
    )
    return jsonify({"message": f"Tailor status updated to {new_status}.", "tailor": tailor})


# ---------------------------------------------------------------------------
# Customer Measurements CRUD APIs (DynamoDB Composite Key: user_id + measurement_id)
# ---------------------------------------------------------------------------

@app.route("/api/measurements", methods=["GET"])
@login_required_api
def api_list_measurements(user: Dict[str, Any]):
    target_user_id = user["user_id"]
    if user["role"] == "admin" and request.args.get("user_id"):
        target_user_id = sanitize_text(request.args.get("user_id"), 40)
    items = store.list_items("measurements", pk_value=target_user_id)
    items.sort(key=lambda m: (not m.get("is_default", False), m.get("updated_at", "")), reverse=False)
    return jsonify({"measurements": items})


@app.route("/api/measurements", methods=["POST"])
@role_required_api("customer", "admin")
def api_create_measurement(user: Dict[str, Any]):
    data = request.get_json(silent=True) or {}
    profile_name = sanitize_text(data.get("profile_name"), 80)
    if len(profile_name) < 2:
        return jsonify({"error": "Please enter a name for this measurement profile."}), 400

    unit = sanitize_text(data.get("unit") or "inches", 10).lower()
    if unit not in ("inches", "cm"):
        unit = "inches"

    is_default = bool(data.get("is_default", False))
    existing = store.list_items("measurements", pk_value=user["user_id"])
    if not existing:
        is_default = True
    if is_default:
        for row in existing:
            if row.get("is_default"):
                row["is_default"] = False
                store.put_item("measurements", row)

    record = {
        "user_id": user["user_id"],
        "measurement_id": make_id("MSR"),
        "profile_name": profile_name,
        "garment_type": sanitize_text(data.get("garment_type") or "Shirt / Top", 40),
        "unit": unit,
        "chest": max(0.0, to_float(data.get("chest"), 0.0) or 0.0),
        "waist": max(0.0, to_float(data.get("waist"), 0.0) or 0.0),
        "hip": max(0.0, to_float(data.get("hip"), 0.0) or 0.0),
        "shoulder": max(0.0, to_float(data.get("shoulder"), 0.0) or 0.0),
        "sleeve": max(0.0, to_float(data.get("sleeve"), 0.0) or 0.0),
        "neck": max(0.0, to_float(data.get("neck"), 0.0) or 0.0),
        "inseam": max(0.0, to_float(data.get("inseam"), 0.0) or 0.0),
        "outseam": max(0.0, to_float(data.get("outseam"), 0.0) or 0.0),
        "garment_length": max(0.0, to_float(data.get("garment_length"), 0.0) or 0.0),
        "fit_preference": sanitize_text(data.get("fit_preference") or "Tailored Fit", 30),
        "notes": sanitize_text(data.get("notes"), 300),
        "is_default": is_default,
        "updated_at": utc_now_iso(),
    }
    store.put_item("measurements", record)
    return jsonify({"message": "Measurement profile saved.", "measurement": record}), 201


@app.route("/api/measurements/<measurement_id>", methods=["PUT"])
@role_required_api("customer", "admin")
def api_update_measurement(user: Dict[str, Any], measurement_id: str):
    record = store.get_item("measurements", user["user_id"], measurement_id)
    if not record:
        return jsonify({"error": "Measurement profile not found."}), 404
    data = request.get_json(silent=True) or {}

    for field in ("profile_name", "garment_type", "fit_preference", "notes"):
        if field in data:
            record[field] = sanitize_text(data[field], 300 if field == "notes" else 80)
    if "unit" in data and str(data["unit"]).lower() in ("inches", "cm"):
        record["unit"] = str(data["unit"]).lower()
    for num_field in ("chest", "waist", "hip", "shoulder", "sleeve", "neck", "inseam", "outseam", "garment_length"):
        if num_field in data:
            val = to_float(data[num_field], 0.0)
            record[num_field] = max(0.0, val or 0.0)
    if data.get("is_default"):
        for row in store.list_items("measurements", pk_value=user["user_id"]):
            if row.get("measurement_id") != measurement_id and row.get("is_default"):
                row["is_default"] = False
                store.put_item("measurements", row)
        record["is_default"] = True
    record["updated_at"] = utc_now_iso()
    store.put_item("measurements", record)
    return jsonify({"message": "Measurement profile updated.", "measurement": record})


@app.route("/api/measurements/<measurement_id>", methods=["DELETE"])
@role_required_api("customer", "admin")
def api_delete_measurement(user: Dict[str, Any], measurement_id: str):
    deleted = store.delete_item("measurements", user["user_id"], measurement_id)
    if not deleted:
        return jsonify({"error": "Measurement profile not found."}), 404
    return jsonify({"message": "Measurement profile deleted."})


# ---------------------------------------------------------------------------
# Appointments, Orders & Pickup/Delivery Scheduling APIs
# ---------------------------------------------------------------------------

def _can_view_order(user: Dict[str, Any], order: Dict[str, Any]) -> bool:
    if user["role"] == "admin":
        return True
    if user["role"] == "customer" and order.get("customer_id") == user["user_id"]:
        return True
    if user["role"] == "tailor" and order.get("tailor_id") == user["user_id"]:
        return True
    return False


@app.route("/api/orders", methods=["GET"])
@login_required_api
def api_list_orders(user: Dict[str, Any]):
    status_filter = sanitize_text(request.args.get("status"), 40)
    orders = store.list_items("orders")

    if user["role"] == "customer":
        orders = [o for o in orders if o.get("customer_id") == user["user_id"]]
    elif user["role"] == "tailor":
        orders = [o for o in orders if o.get("tailor_id") == user["user_id"]]

    if status_filter and status_filter.lower() != "all":
        orders = [o for o in orders if o.get("status", "").lower() == status_filter.lower()]

    orders.sort(key=lambda o: o.get("created_at", ""), reverse=True)
    return jsonify({"orders": orders})


@app.route("/api/orders/<order_id>", methods=["GET"])
@login_required_api
def api_get_order(user: Dict[str, Any], order_id: str):
    order = store.get_item("orders", order_id)
    if not order:
        return jsonify({"error": "Order not found."}), 404
    if not _can_view_order(user, order):
        return jsonify({"error": "Access denied for this order."}), 403
    return jsonify({"order": order})


@app.route("/api/orders", methods=["POST"])
@role_required_api("customer", "admin")
def api_create_order(user: Dict[str, Any]):
    data = request.get_json(silent=True) or {}
    service_id = sanitize_text(data.get("service_id"), 40)
    tailor_id = sanitize_text(data.get("tailor_id"), 40)
    measurement_id = sanitize_text(data.get("measurement_id"), 40)

    service = store.get_item("services", service_id)
    if not service:
        return jsonify({"error": "Please select a valid tailoring service."}), 400

    # Tailor assignment (optional -> auto-pick approved tailor matching category if omitted)
    tailor = None
    if tailor_id:
        tailor = store.get_item("tailors", tailor_id)
        if not tailor or tailor.get("approval_status") != "approved":
            return jsonify({"error": "Selected tailor is unavailable or not yet approved."}), 400
    else:
        approved = [t for t in store.list_items("tailors") if t.get("approval_status") == "approved"]
        matching = [t for t in approved if service.get("category") in t.get("specialties", [])]
        tailor = matching[0] if matching else (approved[0] if approved else None)

    appointment_date = sanitize_text(data.get("appointment_date"), 20)
    pickup_date = sanitize_text(data.get("pickup_date"), 20) or appointment_date
    delivery_date = sanitize_text(data.get("delivery_date"), 20)
    if not is_valid_date(appointment_date):
        return jsonify({"error": "Please provide a valid appointment date (YYYY-MM-DD)."}), 400
    if not is_valid_date(pickup_date):
        return jsonify({"error": "Please provide a valid pickup date (YYYY-MM-DD)."}), 400
    if not is_valid_date(delivery_date):
        return jsonify({"error": "Please provide a valid delivery date (YYYY-MM-DD)."}), 400
    if delivery_date < pickup_date:
        return jsonify({"error": "Delivery date must be on or after the pickup date."}), 400

    pickup_address = sanitize_text(data.get("pickup_address"), 240) or user.get("address", "")
    delivery_address = sanitize_text(data.get("delivery_address"), 240) or pickup_address
    if len(pickup_address) < 5:
        return jsonify({"error": "Please enter a complete pickup address."}), 400

    urgency = sanitize_text(data.get("urgency") or "standard", 20).lower()
    if urgency not in URGENCY_SURCHARGES:
        urgency = "standard"

    measurement_snapshot = None
    if measurement_id:
        measurement_snapshot = store.get_item("measurements", user["user_id"], measurement_id)

    base_price = float(service.get("base_price", 0))
    surcharge = URGENCY_SURCHARGES[urgency]
    total_price = round(base_price + surcharge, 2)
    now = utc_now_iso()
    order_id = f"TB-{datetime.now().year}-{uuid.uuid4().hex[:4].upper()}"

    order = {
        "order_id": order_id,
        "customer_id": user["user_id"],
        "customer_name": user["full_name"],
        "customer_email": user["email"],
        "customer_phone": sanitize_text(data.get("customer_phone"), 30) or user.get("phone", ""),
        "tailor_id": tailor["tailor_id"] if tailor else "",
        "tailor_name": tailor["full_name"] if tailor else "Unassigned",
        "studio_name": tailor["studio_name"] if tailor else "Awaiting Assignment",
        "service_id": service["service_id"],
        "service_name": service["name"],
        "service_category": service["category"],
        "measurement_id": measurement_id if measurement_snapshot else "",
        "measurement_snapshot": measurement_snapshot,
        "appointment_type": sanitize_text(data.get("appointment_type") or "Home Measurement Visit", 50),
        "appointment_date": appointment_date,
        "appointment_slot": sanitize_text(data.get("appointment_slot") or TIME_SLOTS[0], 40),
        "pickup_date": pickup_date,
        "pickup_slot": sanitize_text(data.get("pickup_slot") or TIME_SLOTS[0], 40),
        "pickup_address": pickup_address,
        "delivery_date": delivery_date,
        "delivery_slot": sanitize_text(data.get("delivery_slot") or TIME_SLOTS[3], 40),
        "delivery_address": delivery_address,
        "fabric_source": sanitize_text(data.get("fabric_source") or "Customer-Provided Fabric", 60),
        "fabric_notes": sanitize_text(data.get("fabric_notes"), 400),
        "preferences": sanitize_text(data.get("preferences"), 400),
        "urgency": urgency,
        "base_price": base_price,
        "surcharge": surcharge,
        "total_price": total_price,
        "status": "Pending Approval",
        "tailor_notes": "",
        "status_history": [
            {
                "status": "Pending Approval",
                "note": "Order placed and automated confirmation dispatched.",
                "actor": user["full_name"],
                "timestamp": now,
            }
        ],
        "created_at": now,
        "updated_at": now,
    }
    store.put_item("orders", order)

    notification = notifier.send(
        event_type="ORDER_BOOKED",
        recipient_email=user["email"],
        subject=f"Booking Confirmed: {order_id} — {service['name']}",
        message=(
            f"Hi {user['full_name']}, your TailorBooking appointment ({order_id}) for {service['name']} "
            f"with {order['studio_name']} is confirmed. Pickup: {pickup_date} ({order['pickup_slot']}). "
            f"Target delivery: {delivery_date} ({order['delivery_slot']}). Total: ${total_price:.2f}."
        ),
        order_id=order_id,
    )
    if tailor and tailor.get("email"):
        notifier.send(
            event_type="ORDER_ASSIGNED",
            recipient_email=tailor["email"],
            subject=f"New Tailoring Order Assigned: {order_id}",
            message=(
                f"You have a new {service['name']} order from {user['full_name']}. "
                f"Appointment: {appointment_date} | Target Delivery: {delivery_date}."
            ),
            order_id=order_id,
        )

    return jsonify({
        "message": f"Booking confirmed! Reference ID: {order_id}",
        "order": order,
        "notification": notification,
    }), 201


@app.route("/api/orders/<order_id>", methods=["PUT"])
@login_required_api
def api_update_order_schedule(user: Dict[str, Any], order_id: str):
    order = store.get_item("orders", order_id)
    if not order:
        return jsonify({"error": "Order not found."}), 404
    if not _can_view_order(user, order):
        return jsonify({"error": "Access denied."}), 403
    if order.get("status") in ("Delivered", "Cancelled") and user["role"] != "admin":
        return jsonify({"error": "Completed or cancelled orders cannot be rescheduled."}), 400

    data = request.get_json(silent=True) or {}
    pickup_date = sanitize_text(data.get("pickup_date") or order["pickup_date"], 20)
    delivery_date = sanitize_text(data.get("delivery_date") or order["delivery_date"], 20)
    if not is_valid_date(pickup_date) or not is_valid_date(delivery_date):
        return jsonify({"error": "Invalid pickup or delivery date format."}), 400
    if delivery_date < pickup_date:
        return jsonify({"error": "Delivery date cannot be earlier than pickup date."}), 400

    order["pickup_date"] = pickup_date
    order["pickup_slot"] = sanitize_text(data.get("pickup_slot") or order["pickup_slot"], 40)
    order["pickup_address"] = sanitize_text(data.get("pickup_address") or order["pickup_address"], 240)
    order["delivery_date"] = delivery_date
    order["delivery_slot"] = sanitize_text(data.get("delivery_slot") or order["delivery_slot"], 40)
    order["delivery_address"] = sanitize_text(data.get("delivery_address") or order["delivery_address"], 240)
    if "preferences" in data:
        order["preferences"] = sanitize_text(data["preferences"], 400)
    if "fabric_notes" in data:
        order["fabric_notes"] = sanitize_text(data["fabric_notes"], 400)
    order["updated_at"] = utc_now_iso()
    order.setdefault("status_history", []).append({
        "status": order["status"],
        "note": f"Schedule updated — Pickup: {pickup_date}, Delivery: {delivery_date}.",
        "actor": user["full_name"],
        "timestamp": order["updated_at"],
    })
    store.put_item("orders", order)

    notifier.send(
        event_type="PICKUP_DELIVERY_UPDATED",
        recipient_email=order.get("customer_email", ""),
        subject=f"Schedule Updated: {order_id}",
        message=(
            f"Pickup/delivery schedule updated by {user['full_name']}. "
            f"Pickup: {pickup_date} ({order['pickup_slot']}). "
            f"Delivery: {delivery_date} ({order['delivery_slot']})."
        ),
        order_id=order_id,
    )
    return jsonify({"message": "Order schedule updated.", "order": order})


@app.route("/api/orders/<order_id>/status", methods=["PUT"])
@role_required_api("tailor", "admin")
def api_update_order_status(user: Dict[str, Any], order_id: str):
    order = store.get_item("orders", order_id)
    if not order:
        return jsonify({"error": "Order not found."}), 404
    if user["role"] == "tailor" and order.get("tailor_id") != user["user_id"]:
        return jsonify({"error": "You can only update orders assigned to you."}), 403

    data = request.get_json(silent=True) or {}
    new_status = sanitize_text(data.get("status"), 40)
    note = sanitize_text(data.get("note"), 300)

    if new_status not in ORDER_STATUSES:
        return jsonify({"error": "Invalid order status."}), 400
    if user["role"] == "tailor" and new_status not in TAILOR_ALLOWED_STATUSES:
        return jsonify({"error": "Tailors cannot set this status."}), 403

    order["status"] = new_status
    if note:
        order["tailor_notes"] = note
    order["updated_at"] = utc_now_iso()
    order.setdefault("status_history", []).append({
        "status": new_status,
        "note": note or f"Order moved to {new_status}.",
        "actor": user["full_name"],
        "timestamp": order["updated_at"],
    })
    store.put_item("orders", order)

    if new_status == "Delivered" and order.get("tailor_id"):
        recompute_tailor_rating(order["tailor_id"])

    notifier.send(
        event_type="ORDER_STATUS_UPDATED",
        recipient_email=order.get("customer_email", ""),
        subject=f"Order Update: {order_id} is now {new_status}",
        message=(
            f"Hi {order.get('customer_name')}, {order.get('tailor_name')} updated your "
            f"{order.get('service_name')} order ({order_id}) to '{new_status}'."
            + (f" Tailor note: {note}" if note else "")
        ),
        order_id=order_id,
    )
    return jsonify({"message": f"Order status updated to {new_status}.", "order": order})


@app.route("/api/orders/<order_id>/assign", methods=["PUT"])
@role_required_api("admin")
def api_assign_tailor(user: Dict[str, Any], order_id: str):
    order = store.get_item("orders", order_id)
    if not order:
        return jsonify({"error": "Order not found."}), 404
    data = request.get_json(silent=True) or {}
    tailor_id = sanitize_text(data.get("tailor_id"), 40)
    tailor = store.get_item("tailors", tailor_id)
    if not tailor or tailor.get("approval_status") != "approved":
        return jsonify({"error": "Please select an approved tailor."}), 400

    order["tailor_id"] = tailor["tailor_id"]
    order["tailor_name"] = tailor["full_name"]
    order["studio_name"] = tailor["studio_name"]
    if order.get("status") == "Pending Approval":
        order["status"] = "Pickup Scheduled"
    order["updated_at"] = utc_now_iso()
    order.setdefault("status_history", []).append({
        "status": order["status"],
        "note": f"Assigned to {tailor['full_name']} ({tailor['studio_name']}).",
        "actor": user["full_name"],
        "timestamp": order["updated_at"],
    })
    store.put_item("orders", order)

    notifier.send(
        event_type="ORDER_ASSIGNED",
        recipient_email=tailor.get("email", ""),
        subject=f"Order Assigned: {order_id}",
        message=f"Administrator assigned order {order_id} ({order['service_name']}) to your studio.",
        order_id=order_id,
    )
    notifier.send(
        event_type="ORDER_STATUS_UPDATED",
        recipient_email=order.get("customer_email", ""),
        subject=f"Tailor Confirmed for {order_id}",
        message=f"Your order is assigned to {tailor['studio_name']} ({tailor['full_name']}).",
        order_id=order_id,
    )
    return jsonify({"message": f"Assigned to {tailor['studio_name']}.", "order": order})


@app.route("/api/orders/<order_id>", methods=["DELETE"])
@login_required_api
def api_cancel_or_delete_order(user: Dict[str, Any], order_id: str):
    order = store.get_item("orders", order_id)
    if not order:
        return jsonify({"error": "Order not found."}), 404
    if user["role"] == "admin":
        store.delete_item("orders", order_id)
        return jsonify({"message": f"Order {order_id} deleted."})
    if user["role"] == "customer" and order.get("customer_id") == user["user_id"]:
        if order.get("status") not in ("Pending Approval", "Pickup Scheduled"):
            return jsonify({"error": "Orders already in stitching cannot be cancelled directly. Please raise an escalation."}), 400
        order["status"] = "Cancelled"
        order["updated_at"] = utc_now_iso()
        order.setdefault("status_history", []).append({
            "status": "Cancelled",
            "note": "Cancelled by customer prior to cutting.",
            "actor": user["full_name"],
            "timestamp": order["updated_at"],
        })
        store.put_item("orders", order)
        notifier.send(
            event_type="ORDER_CANCELLED",
            recipient_email=order.get("customer_email", ""),
            subject=f"Order Cancelled: {order_id}",
            message=f"Your TailorBooking order {order_id} has been cancelled as requested.",
            order_id=order_id,
        )
        return jsonify({"message": f"Order {order_id} cancelled.", "order": order})
    return jsonify({"error": "You do not have permission to delete this order."}), 403


# ---------------------------------------------------------------------------
# Feedback & Reviews APIs
# ---------------------------------------------------------------------------

@app.route("/api/feedback", methods=["GET"])
def api_list_feedback():
    user = get_current_user()
    items = store.list_items("feedback")
    if user and user.get("role") == "admin":
        pass
    elif user and user.get("role") == "tailor":
        items = [f for f in items if f.get("tailor_id") == user["user_id"] and f.get("is_visible", True)]
    elif user and user.get("role") == "customer":
        items = [f for f in items if f.get("customer_id") == user["user_id"] or f.get("is_visible", True)]
    else:
        items = [f for f in items if f.get("is_visible", True)]

    items.sort(key=lambda f: f.get("created_at", ""), reverse=True)
    return jsonify({"feedback": items})


@app.route("/api/feedback", methods=["POST"])
@role_required_api("customer", "admin")
def api_create_feedback(user: Dict[str, Any]):
    data = request.get_json(silent=True) or {}
    order_id = sanitize_text(data.get("order_id"), 40)
    rating = to_float(data.get("rating"))
    comment = sanitize_text(data.get("comment"), 500)

    if rating is None or rating < 1 or rating > 5:
        return jsonify({"error": "Rating must be between 1 and 5 stars."}), 400
    if len(comment) < 5:
        return jsonify({"error": "Please write a short feedback comment (at least 5 characters)."}), 400

    order = store.get_item("orders", order_id) if order_id else None
    if order_id and not order:
        return jsonify({"error": "Referenced order not found."}), 404
    if order and user["role"] == "customer" and order.get("customer_id") != user["user_id"]:
        return jsonify({"error": "You can only review your own orders."}), 403

    record = {
        "feedback_id": make_id("FDB"),
        "order_id": order["order_id"] if order else "",
        "customer_id": user["user_id"],
        "customer_name": user["full_name"],
        "tailor_id": order.get("tailor_id", "") if order else sanitize_text(data.get("tailor_id"), 40),
        "tailor_name": order.get("tailor_name", "") if order else "",
        "service_name": order.get("service_name", "General Platform Feedback") if order else "General Platform Feedback",
        "rating": int(round(rating)),
        "comment": comment,
        "admin_reply": "",
        "is_visible": True,
        "created_at": utc_now_iso(),
    }
    store.put_item("feedback", record)
    if record.get("tailor_id"):
        recompute_tailor_rating(record["tailor_id"])

    notifier.send(
        event_type="FEEDBACK_RECEIVED",
        recipient_email="admin@tailorbooking.demo",
        subject=f"New {record['rating']}★ Review from {user['full_name']}",
        message=f"Order {record['order_id'] or 'General'}: {comment}",
        order_id=record["order_id"],
    )
    return jsonify({"message": "Thank you! Your feedback has been submitted.", "feedback": record}), 201


@app.route("/api/feedback/<feedback_id>", methods=["PUT"])
@role_required_api("admin")
def api_moderate_feedback(user: Dict[str, Any], feedback_id: str):
    item = store.get_item("feedback", feedback_id)
    if not item:
        return jsonify({"error": "Feedback entry not found."}), 404
    data = request.get_json(silent=True) or {}
    if "admin_reply" in data:
        item["admin_reply"] = sanitize_text(data["admin_reply"], 400)
    if "is_visible" in data:
        item["is_visible"] = bool(data["is_visible"])
    store.put_item("feedback", item)
    if item.get("tailor_id"):
        recompute_tailor_rating(item["tailor_id"])
    return jsonify({"message": "Feedback updated.", "feedback": item})


@app.route("/api/feedback/<feedback_id>", methods=["DELETE"])
@role_required_api("admin")
def api_delete_feedback(user: Dict[str, Any], feedback_id: str):
    item = store.get_item("feedback", feedback_id)
    if not item:
        return jsonify({"error": "Feedback entry not found."}), 404
    store.delete_item("feedback", feedback_id)
    if item.get("tailor_id"):
        recompute_tailor_rating(item["tailor_id"])
    return jsonify({"message": "Feedback removed."})


# ---------------------------------------------------------------------------
# Escalations & Complaints APIs
# ---------------------------------------------------------------------------

@app.route("/api/escalations", methods=["GET"])
@login_required_api
def api_list_escalations(user: Dict[str, Any]):
    items = store.list_items("escalations")
    if user["role"] == "customer":
        items = [e for e in items if e.get("customer_id") == user["user_id"]]
    elif user["role"] == "tailor":
        items = [e for e in items if e.get("tailor_id") == user["user_id"]]
    items.sort(key=lambda e: e.get("updated_at", e.get("created_at", "")), reverse=True)
    return jsonify({"escalations": items})


@app.route("/api/escalations", methods=["POST"])
@login_required_api
def api_create_escalation(user: Dict[str, Any]):
    data = request.get_json(silent=True) or {}
    order_id = sanitize_text(data.get("order_id"), 40)
    subject = sanitize_text(data.get("subject"), 120)
    description = sanitize_text(data.get("description"), 600)
    category = sanitize_text(data.get("category") or "Service Concern", 60)
    priority = sanitize_text(data.get("priority") or "medium", 20).lower()

    if len(subject) < 4 or len(description) < 10:
        return jsonify({"error": "Please provide a clear subject and description (min 10 characters)."}), 400
    if priority not in ESCALATION_PRIORITIES:
        priority = "medium"

    order = store.get_item("orders", order_id) if order_id else None
    now = utc_now_iso()
    record = {
        "escalation_id": make_id("ESC"),
        "order_id": order["order_id"] if order else order_id,
        "customer_id": user["user_id"],
        "customer_name": user["full_name"],
        "customer_email": user["email"],
        "tailor_id": order.get("tailor_id", "") if order else "",
        "tailor_name": order.get("tailor_name", "") if order else "",
        "category": category,
        "priority": priority,
        "subject": subject,
        "description": description,
        "status": "open",
        "resolution_notes": "",
        "created_at": now,
        "updated_at": now,
    }
    store.put_item("escalations", record)

    notifier.send(
        event_type="ESCALATION_CREATED",
        recipient_email="admin@tailorbooking.demo",
        subject=f"[{priority.upper()}] Escalation: {subject}",
        message=f"Raised by {user['full_name']} ({order_id or 'General'}): {description}",
        order_id=record["order_id"],
    )
    return jsonify({"message": f"Escalation {record['escalation_id']} submitted. Our team will review it shortly.", "escalation": record}), 201


@app.route("/api/escalations/<escalation_id>", methods=["PUT"])
@role_required_api("admin")
def api_update_escalation(user: Dict[str, Any], escalation_id: str):
    item = store.get_item("escalations", escalation_id)
    if not item:
        return jsonify({"error": "Escalation not found."}), 404
    data = request.get_json(silent=True) or {}
    new_status = sanitize_text(data.get("status") or item["status"], 20).lower()
    if new_status not in ESCALATION_STATUSES:
        return jsonify({"error": "Invalid escalation status."}), 400
    notes = sanitize_text(data.get("resolution_notes"), 500)
    priority = sanitize_text(data.get("priority") or item["priority"], 20).lower()
    if priority in ESCALATION_PRIORITIES:
        item["priority"] = priority
    item["status"] = new_status
    if notes:
        item["resolution_notes"] = notes
    item["updated_at"] = utc_now_iso()
    store.put_item("escalations", item)

    notifier.send(
        event_type="ESCALATION_RESOLVED" if new_status in ("resolved", "closed") else "ESCALATION_UPDATED",
        recipient_email=item.get("customer_email", ""),
        subject=f"Escalation {escalation_id} Update: {new_status.replace('_', ' ').title()}",
        message=(
            f"Your escalation '{item['subject']}' is now {new_status.replace('_', ' ').upper()}."
            + (f" Resolution: {notes}" if notes else "")
        ),
        order_id=item.get("order_id", ""),
    )
    return jsonify({"message": "Escalation updated.", "escalation": item})


@app.route("/api/escalations/<escalation_id>", methods=["DELETE"])
@role_required_api("admin")
def api_delete_escalation(user: Dict[str, Any], escalation_id: str):
    if not store.delete_item("escalations", escalation_id):
        return jsonify({"error": "Escalation not found."}), 404
    return jsonify({"message": "Escalation deleted."})


# ---------------------------------------------------------------------------
# Notifications (SNS Audit Log) & Admin Users APIs
# ---------------------------------------------------------------------------

@app.route("/api/notifications", methods=["GET"])
@login_required_api
def api_list_notifications(user: Dict[str, Any]):
    items = store.list_items("notifications")
    if user["role"] != "admin":
        email = user.get("email", "").lower()
        items = [n for n in items if n.get("recipient_email", "").lower() == email]
    items.sort(key=lambda n: n.get("created_at", ""), reverse=True)
    return jsonify({"notifications": items[:100]})


@app.route("/api/notifications/test", methods=["POST"])
@role_required_api("admin")
def api_test_notification(user: Dict[str, Any]):
    data = request.get_json(silent=True) or {}
    recipient = sanitize_text(data.get("recipient_email"), 120) or user["email"]
    subject = sanitize_text(data.get("subject"), 100) or "TailorBooking SNS Test Alert"
    message = sanitize_text(data.get("message"), 300) or "Verification notification sent from the TailorBooking Admin Command Center."
    notif = notifier.send(
        event_type="TEST_NOTIFICATION",
        recipient_email=recipient,
        subject=subject,
        message=message,
    )
    return jsonify({"message": f"Notification dispatched ({notif['status']}).", "notification": notif})


@app.route("/api/admin/users", methods=["GET"])
@role_required_api("admin")
def api_admin_users(user: Dict[str, Any]):
    users = [public_user(u) for u in store.list_items("users")]
    users.sort(key=lambda u: u.get("created_at", ""), reverse=True)
    return jsonify({"users": users})


@app.route("/api/admin/analytics", methods=["GET"])
@role_required_api("admin")
def api_admin_analytics(user: Dict[str, Any]):
    orders = store.list_items("orders")
    tailors = store.list_items("tailors")
    escalations = store.list_items("escalations")
    feedback = store.list_items("feedback")
    users = store.list_items("users")
    notifications = store.list_items("notifications")

    revenue = round(sum(float(o.get("total_price", 0)) for o in orders if o.get("status") != "Cancelled"), 2)
    status_counts: Dict[str, int] = {}
    for o in orders:
        st = o.get("status", "Pending Approval")
        status_counts[st] = status_counts.get(st, 0) + 1

    return jsonify({
        "kpis": {
            "total_orders": len(orders),
            "active_orders": sum(1 for o in orders if o.get("status") not in ("Delivered", "Cancelled")),
            "delivered_orders": sum(1 for o in orders if o.get("status") == "Delivered"),
            "revenue": revenue,
            "pending_tailors": sum(1 for t in tailors if t.get("approval_status") == "pending"),
            "approved_tailors": sum(1 for t in tailors if t.get("approval_status") == "approved"),
            "open_escalations": sum(1 for e in escalations if e.get("status") in ("open", "in_review")),
            "total_customers": sum(1 for u in users if u.get("role") == "customer"),
            "avg_rating": (
                round(sum(float(f.get("rating", 0)) for f in feedback) / len(feedback), 2)
                if feedback else 0.0
            ),
            "notifications_sent": len(notifications),
        },
        "orders_by_status": status_counts,
        "mode": APP_MODE,
        "region": AWS_REGION,
        "sns_configured": bool(SNS_TOPIC_ARN),
    })


# ---------------------------------------------------------------------------
# Optional AWS DynamoDB Table Bootstrap CLI (uses IAM default credentials)
# ---------------------------------------------------------------------------

def create_dynamodb_tables_cli() -> int:
    """Create all TailorBooking DynamoDB tables with PAY_PER_REQUEST billing."""
    client = boto3.client("dynamodb", region_name=AWS_REGION)
    created = 0
    for collection, table_name in TABLE_NAMES.items():
        pk_name, sk_name = TABLE_KEYS[collection]
        key_schema = [{"AttributeName": pk_name, "KeyType": "HASH"}]
        attr_defs = [{"AttributeName": pk_name, "AttributeType": "S"}]
        if sk_name:
            key_schema.append({"AttributeName": sk_name, "KeyType": "RANGE"})
            attr_defs.append({"AttributeName": sk_name, "AttributeType": "S"})
        try:
            client.describe_table(TableName=table_name)
            print(f"[SKIP] Table already exists: {table_name}")
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code")
            if code != "ResourceNotFoundException":
                print(f"[ERROR] {table_name}: {exc}")
                return 1
            client.create_table(
                TableName=table_name,
                KeySchema=key_schema,
                AttributeDefinitions=attr_defs,
                BillingMode="PAY_PER_REQUEST",
            )
            print(f"[CREATE] Provisioning table: {table_name} (PK={pk_name}" + (f", SK={sk_name}" if sk_name else "") + ")")
            created += 1
    print(f"Done. Newly created tables: {created}")
    return 0


# ---------------------------------------------------------------------------
# Entrypoint
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="TailorBooking Flask & AWS Server")
    parser.add_argument("--create-tables", action="store_true", help="Provision DynamoDB tables via IAM credentials")
    parser.add_argument("--port", type=int, default=int(os.getenv("PORT", "5000")), help="Port to bind")
    parser.add_argument("--host", default=os.getenv("HOST", "127.0.0.1"), help="Host interface to bind")
    args = parser.parse_args()

    if args.create_tables:
        sys.exit(create_dynamodb_tables_cli())

    debug_flag = os.getenv("FLASK_DEBUG", "0").strip() in ("1", "true", "yes")
    logger.info("Serving TailorBooking on http://%s:%d [mode=%s]", args.host, args.port, APP_MODE)
    app.run(host=args.host, port=args.port, debug=debug_flag)
