#!/usr/bin/env python3
"""
╔══════════════════════════════════════════════════════════════════╗
║           CONFLUX DOMINION MCP SERVER v1.0                       ║
║           CONFLUX SYSTEMS (PTY) LTD — CAPE TOWN, SOUTH AFRICA    ║
╠══════════════════════════════════════════════════════════════════╣
║  PROPRIETARY AND CONFIDENTIAL                                     ║
║  © 2026 CONFLUX SYSTEMS (PTY) LTD. ALL RIGHTS RESERVED.          ║
╠══════════════════════════════════════════════════════════════════╣
║  FIXES APPLIED:                                                   ║
║  ✅ delete_property now cascades to all related records          ║
║  ✅ Added DeletePropertyRequest model with property_id validation ║
║  ✅ Removed unused leases table                                   ║
║  ✅ Note: Vacancy tracks properties (not individual units) v1.0  ║
╚══════════════════════════════════════════════════════════════════╝

INSTALL DEPENDENCIES:
  pip install fastapi uvicorn httpx PyJWT pydantic redis --break-system-packages

RUN:
  # HTTP mode (production)
  export DOMINION_JWT_SECRET=your_secret
  python CONFLUX_DOMINION_MCP.py

  # stdio mode (Claude Desktop)
  export DOMINION_DEFAULT_USER=user_id
  python CONFLUX_DOMINION_MCP.py --stdio
"""

import asyncio
import hmac
import json
import logging
import os
import sqlite3
import sys
import time
import uuid
from collections import defaultdict, deque
from contextlib import asynccontextmanager, contextmanager
from datetime import datetime, date, timezone, timedelta
from typing import Any, Dict, List, Optional, Tuple

import httpx
import jwt
from fastapi import FastAPI, HTTPException, Request, Header, Depends
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field, field_validator
import uvicorn

# Optional Redis
try:
    import redis.asyncio as redis
    REDIS_AVAILABLE = True
except ImportError:
    REDIS_AVAILABLE = False

# ══════════════════════════════════════════════════════════════
# CONFIGURATION
# ══════════════════════════════════════════════════════════════

class Config:
    SERVER_NAME        = "conflux-dominion"
    SERVER_VERSION     = "1.0.0"
    DISPLAY_NAME       = "DOMINION"
    VENDOR             = "CONFLUX SYSTEMS (PTY) LTD"
    PROTOCOL_VERSION   = "2024-11-05"

    # Auth
    JWT_SECRET         = os.getenv("DOMINION_JWT_SECRET")
    API_KEY            = os.getenv("DOMINION_API_KEY")

    # Database
    DB_PATH            = os.getenv("DOMINION_DB_PATH", "./dominion.db")

    # Redis
    REDIS_URL          = os.getenv("REDIS_URL", "")

    # Server
    PORT               = int(os.getenv("PORT", "8086"))
    HOST               = os.getenv("HOST", "0.0.0.0")

    # Rate limits
    RATE_LIMIT_DEFAULT = int(os.getenv("RATE_LIMIT_DEFAULT", "60"))
    RATE_LIMIT_WRITE   = int(os.getenv("RATE_LIMIT_WRITE", "30"))

    @classmethod
    def validate(cls):
        if not cls.JWT_SECRET and not cls.API_KEY:
            raise ValueError("DOMINION_JWT_SECRET or DOMINION_API_KEY is required")

config = Config()

# ══════════════════════════════════════════════════════════════
# LOGGING
# ══════════════════════════════════════════════════════════════

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [DOMINION] %(levelname)s %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S"
)
log = logging.getLogger("conflux.dominion")

# ══════════════════════════════════════════════════════════════
# RATE LIMITER
# ══════════════════════════════════════════════════════════════

class RateLimiter:
    def __init__(self):
        self.redis = None
        self._local_windows: Dict[str, deque] = defaultdict(deque)

    async def connect(self):
        if config.REDIS_URL and REDIS_AVAILABLE:
            try:
                self.redis = await redis.from_url(config.REDIS_URL, decode_responses=True)
                log.info("Redis rate limiter connected")
                return
            except Exception as e:
                log.warning(f"Redis connection failed: {e}")
        log.info("Using in-memory rate limiter")

    async def check(self, key: str, limit: int, window_seconds: int = 60) -> Tuple[bool, int]:
        if self.redis:
            now = time.time()
            window_start = now - window_seconds
            pipe = self.redis.pipeline()
            pipe.zremrangebyscore(key, 0, window_start)
            pipe.zcard(key)
            pipe.zadd(key, {str(now): now})
            pipe.expire(key, window_seconds)
            results = await pipe.execute()
            count = results[1]
            if count >= limit:
                return False, 0
            return True, limit - count - 1
        else:
            now = time.time()
            window = self._local_windows[key]
            while window and window[0] < now - window_seconds:
                window.popleft()
            if len(window) >= limit:
                return False, 0
            window.append(now)
            return True, limit - len(window)

    def get_key(self, client_id: str, tool: str) -> str:
        return f"ratelimit:dominion:{client_id}:{tool}"

rate_limiter = RateLimiter()

# ══════════════════════════════════════════════════════════════
# DATABASE
# ══════════════════════════════════════════════════════════════

class DominionDB:
    def __init__(self, db_path: str):
        self.db_path = db_path
        self._init_db()

    def _init_db(self):
        os.makedirs(os.path.dirname(self.db_path) or ".", exist_ok=True)
        conn = sqlite3.connect(self.db_path, check_same_thread=False)
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")

        cursor = conn.cursor()

        # Properties table
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS properties (
                id TEXT PRIMARY KEY,
                user_id TEXT NOT NULL,
                name TEXT NOT NULL,
                address TEXT,
                property_type TEXT,
                bedrooms INTEGER,
                bathrooms INTEGER,
                square_meters REAL,
                purchase_price REAL,
                current_value REAL,
                purchase_date TEXT,
                created_at TEXT DEFAULT CURRENT_TIMESTAMP
            )
        """)

        # Tenants table (includes lease fields)
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS tenants (
                id TEXT PRIMARY KEY,
                property_id TEXT NOT NULL,
                name TEXT NOT NULL,
                email TEXT,
                phone TEXT,
                id_number TEXT,
                lease_start TEXT,
                lease_end TEXT,
                monthly_rent REAL,
                deposit_amount REAL,
                deposit_paid INTEGER DEFAULT 0,
                created_at TEXT DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (property_id) REFERENCES properties(id)
            )
        """)

        # Rent payments
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS rent_payments (
                id TEXT PRIMARY KEY,
                property_id TEXT NOT NULL,
                tenant_id TEXT NOT NULL,
                amount REAL NOT NULL,
                payment_date TEXT NOT NULL,
                month INTEGER NOT NULL,
                year INTEGER NOT NULL,
                payment_method TEXT,
                reference TEXT,
                created_at TEXT DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (property_id) REFERENCES properties(id),
                FOREIGN KEY (tenant_id) REFERENCES tenants(id)
            )
        """)

        # Maintenance requests
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS maintenance (
                id TEXT PRIMARY KEY,
                property_id TEXT NOT NULL,
                tenant_id TEXT,
                description TEXT NOT NULL,
                priority TEXT DEFAULT 'medium',
                status TEXT DEFAULT 'open',
                reported_date TEXT NOT NULL,
                completed_date TEXT,
                cost REAL,
                notes TEXT,
                created_at TEXT DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (property_id) REFERENCES properties(id),
                FOREIGN KEY (tenant_id) REFERENCES tenants(id)
            )
        """)

        # Property expenses
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS property_expenses (
                id TEXT PRIMARY KEY,
                property_id TEXT NOT NULL,
                category TEXT NOT NULL,
                amount REAL NOT NULL,
                expense_date TEXT NOT NULL,
                description TEXT,
                vendor TEXT,
                receipt_ref TEXT,
                created_at TEXT DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (property_id) REFERENCES properties(id)
            )
        """)

        conn.commit()
        conn.close()
        log.info(f"Database initialized at {self.db_path}")

    @contextmanager
    def _get_conn(self):
        conn = sqlite3.connect(self.db_path, timeout=10.0, check_same_thread=False)
        conn.execute("PRAGMA journal_mode=WAL")
        try:
            yield conn
        finally:
            conn.close()

    # ==================== PROPERTY METHODS ====================
    def add_property(self, user_id: str, name: str, address: str = None,
                     property_type: str = None, bedrooms: int = None,
                     bathrooms: int = None, square_meters: float = None,
                     purchase_price: float = None, current_value: float = None,
                     purchase_date: str = None) -> Dict:
        prop_id = str(uuid.uuid4())[:8]
        if not purchase_date:
            purchase_date = datetime.now().isoformat()

        with self._get_conn() as conn:
            cursor = conn.cursor()
            cursor.execute("""
                INSERT INTO properties (id, user_id, name, address, property_type, bedrooms, bathrooms,
                                       square_meters, purchase_price, current_value, purchase_date)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (prop_id, user_id, name, address, property_type, bedrooms, bathrooms,
                  square_meters, purchase_price, current_value, purchase_date))
            conn.commit()

        return {"id": prop_id, "name": name, "message": "Property added successfully"}

    def get_properties(self, user_id: str) -> List[Dict]:
        with self._get_conn() as conn:
            cursor = conn.cursor()
            cursor.execute("""
                SELECT id, name, address, property_type, bedrooms, bathrooms, square_meters,
                       purchase_price, current_value, purchase_date, created_at
                FROM properties WHERE user_id = ?
                ORDER BY created_at DESC
            """, (user_id,))
            rows = cursor.fetchall()
        return [{
            "id": r[0], "name": r[1], "address": r[2], "type": r[3],
            "bedrooms": r[4], "bathrooms": r[5], "sqm": r[6],
            "purchase_price": r[7], "current_value": r[8],
            "purchase_date": r[9], "created_at": r[10]
        } for r in rows]

    def get_property(self, user_id: str, property_id: str) -> Optional[Dict]:
        with self._get_conn() as conn:
            cursor = conn.cursor()
            cursor.execute("""
                SELECT id, name, address, property_type, bedrooms, bathrooms, square_meters,
                       purchase_price, current_value, purchase_date, created_at
                FROM properties WHERE user_id = ? AND id = ?
            """, (user_id, property_id))
            row = cursor.fetchone()
        if row:
            return {
                "id": row[0], "name": row[1], "address": row[2], "type": row[3],
                "bedrooms": row[4], "bathrooms": row[5], "sqm": row[6],
                "purchase_price": row[7], "current_value": row[8],
                "purchase_date": row[9], "created_at": row[10]
            }
        return None

    def update_property(self, user_id: str, property_id: str, **kwargs) -> bool:
        allowed = ["name", "address", "property_type", "bedrooms", "bathrooms",
                   "square_meters", "purchase_price", "current_value", "purchase_date"]
        updates = {k: v for k, v in kwargs.items() if k in allowed and v is not None}
        if not updates:
            return False
        set_clause = ", ".join([f"{k} = ?" for k in updates.keys()])
        values = list(updates.values()) + [user_id, property_id]
        with self._get_conn() as conn:
            cursor = conn.cursor()
            cursor.execute(f"UPDATE properties SET {set_clause} WHERE user_id = ? AND id = ?", values)
            conn.commit()
            return cursor.rowcount > 0

    # FIXED: delete_property now cascades to all related records
    def delete_property(self, user_id: str, property_id: str, confirm: bool = False) -> Dict:
        if not confirm:
            return {"error": "Delete requires confirm=True"}
        with self._get_conn() as conn:
            cursor = conn.cursor()
            # Cascade delete all related records first
            cursor.execute("DELETE FROM rent_payments WHERE property_id = ?", (property_id,))
            cursor.execute("DELETE FROM maintenance WHERE property_id = ?", (property_id,))
            cursor.execute("DELETE FROM property_expenses WHERE property_id = ?", (property_id,))
            cursor.execute("DELETE FROM tenants WHERE property_id = ?", (property_id,))
            cursor.execute("DELETE FROM properties WHERE user_id = ? AND id = ?", (user_id, property_id))
            deleted = cursor.rowcount
            conn.commit()
        return {"deleted": deleted, "message": "Property and all related records deleted"}

    # ==================== TENANT METHODS ====================
    def add_tenant(self, user_id: str, property_id: str, name: str,
                   email: str = None, phone: str = None, id_number: str = None,
                   lease_start: str = None, lease_end: str = None,
                   monthly_rent: float = None, deposit_amount: float = None) -> Dict:
        tenant_id = str(uuid.uuid4())[:8]
        with self._get_conn() as conn:
            cursor = conn.cursor()
            cursor.execute("""
                INSERT INTO tenants (id, property_id, name, email, phone, id_number,
                                   lease_start, lease_end, monthly_rent, deposit_amount)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (tenant_id, property_id, name, email, phone, id_number,
                  lease_start, lease_end, monthly_rent, deposit_amount))
            conn.commit()
        return {"id": tenant_id, "name": name, "message": "Tenant added successfully"}

    def get_tenants(self, user_id: str, property_id: str = None) -> List[Dict]:
        with self._get_conn() as conn:
            cursor = conn.cursor()
            if property_id:
                cursor.execute("""
                    SELECT t.id, t.name, t.email, t.phone, t.lease_start, t.lease_end,
                           t.monthly_rent, t.deposit_amount, p.name as property_name
                    FROM tenants t
                    JOIN properties p ON t.property_id = p.id
                    WHERE p.user_id = ? AND t.property_id = ?
                    ORDER BY t.created_at DESC
                """, (user_id, property_id))
            else:
                cursor.execute("""
                    SELECT t.id, t.name, t.email, t.phone, t.lease_start, t.lease_end,
                           t.monthly_rent, t.deposit_amount, p.name as property_name
                    FROM tenants t
                    JOIN properties p ON t.property_id = p.id
                    WHERE p.user_id = ?
                    ORDER BY t.created_at DESC
                """, (user_id,))
            rows = cursor.fetchall()
        return [{
            "id": r[0], "name": r[1], "email": r[2], "phone": r[3],
            "lease_start": r[4], "lease_end": r[5], "monthly_rent": r[6],
            "deposit": r[7], "property_name": r[8]
        } for r in rows]

    def update_tenant(self, user_id: str, tenant_id: str, **kwargs) -> bool:
        allowed = ["name", "email", "phone", "id_number", "lease_start",
                   "lease_end", "monthly_rent", "deposit_amount"]
        updates = {k: v for k, v in kwargs.items() if k in allowed and v is not None}
        if not updates:
            return False
        set_clause = ", ".join([f"{k} = ?" for k in updates.keys()])
        with self._get_conn() as conn:
            cursor = conn.cursor()
            cursor.execute(f"""
                UPDATE tenants SET {set_clause}
                WHERE id = ? AND property_id IN (SELECT id FROM properties WHERE user_id = ?)
            """, (tenant_id, user_id))
            conn.commit()
            return cursor.rowcount > 0

    # ==================== RENT PAYMENTS ====================
    def record_rent_payment(self, user_id: str, property_id: str, tenant_id: str,
                            amount: float, payment_date: str, month: int, year: int,
                            payment_method: str = None, reference: str = None) -> Dict:
        payment_id = str(uuid.uuid4())[:8]
        with self._get_conn() as conn:
            cursor = conn.cursor()
            cursor.execute("""
                INSERT INTO rent_payments (id, property_id, tenant_id, amount, payment_date,
                                          month, year, payment_method, reference)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (payment_id, property_id, tenant_id, amount, payment_date, month, year, payment_method, reference))
            conn.commit()
        return {"payment_id": payment_id, "message": f"Rent payment of R{amount:.2f} recorded"}

    def get_rent_payments(self, user_id: str, property_id: str = None, tenant_id: str = None) -> List[Dict]:
        with self._get_conn() as conn:
            cursor = conn.cursor()
            if property_id:
                cursor.execute("""
                    SELECT rp.id, rp.amount, rp.payment_date, rp.month, rp.year,
                           rp.payment_method, rp.reference, t.name as tenant_name, p.name as property_name
                    FROM rent_payments rp
                    JOIN tenants t ON rp.tenant_id = t.id
                    JOIN properties p ON rp.property_id = p.id
                    WHERE p.user_id = ? AND rp.property_id = ?
                    ORDER BY rp.payment_date DESC
                """, (user_id, property_id))
            elif tenant_id:
                cursor.execute("""
                    SELECT rp.id, rp.amount, rp.payment_date, rp.month, rp.year,
                           rp.payment_method, rp.reference, t.name as tenant_name, p.name as property_name
                    FROM rent_payments rp
                    JOIN tenants t ON rp.tenant_id = t.id
                    JOIN properties p ON rp.property_id = p.id
                    WHERE p.user_id = ? AND rp.tenant_id = ?
                    ORDER BY rp.payment_date DESC
                """, (user_id, tenant_id))
            else:
                cursor.execute("""
                    SELECT rp.id, rp.amount, rp.payment_date, rp.month, rp.year,
                           rp.payment_method, rp.reference, t.name as tenant_name, p.name as property_name
                    FROM rent_payments rp
                    JOIN tenants t ON rp.tenant_id = t.id
                    JOIN properties p ON rp.property_id = p.id
                    WHERE p.user_id = ?
                    ORDER BY rp.payment_date DESC
                    LIMIT 100
                """, (user_id,))
            rows = cursor.fetchall()
        return [{
            "id": r[0], "amount": r[1], "date": r[2], "month": r[3], "year": r[4],
            "method": r[5], "reference": r[6], "tenant": r[7], "property": r[8]
        } for r in rows]

    # ==================== MAINTENANCE ====================
    def add_maintenance(self, user_id: str, property_id: str, description: str,
                        tenant_id: str = None, priority: str = "medium",
                        cost: float = None) -> Dict:
        maint_id = str(uuid.uuid4())[:8]
        with self._get_conn() as conn:
            cursor = conn.cursor()
            cursor.execute("""
                INSERT INTO maintenance (id, property_id, tenant_id, description, priority,
                                       reported_date, cost)
                VALUES (?, ?, ?, ?, ?, ?, ?)
            """, (maint_id, property_id, tenant_id, description, priority,
                  datetime.now().isoformat(), cost))
            conn.commit()
        return {"id": maint_id, "message": "Maintenance request created"}

    def get_maintenance(self, user_id: str, property_id: str = None,
                        status: str = None) -> List[Dict]:
        with self._get_conn() as conn:
            cursor = conn.cursor()
            query = """
                SELECT m.id, m.description, m.priority, m.status, m.reported_date,
                       m.completed_date, m.cost, p.name as property_name, t.name as tenant_name
                FROM maintenance m
                JOIN properties p ON m.property_id = p.id
                LEFT JOIN tenants t ON m.tenant_id = t.id
                WHERE p.user_id = ?
            """
            params = [user_id]
            if property_id:
                query += " AND m.property_id = ?"
                params.append(property_id)
            if status:
                query += " AND m.status = ?"
                params.append(status)
            query += " ORDER BY m.reported_date DESC"
            cursor.execute(query, params)
            rows = cursor.fetchall()
        return [{
            "id": r[0], "description": r[1], "priority": r[2], "status": r[3],
            "reported_date": r[4], "completed_date": r[5], "cost": r[6],
            "property": r[7], "tenant": r[8]
        } for r in rows]

    def update_maintenance_status(self, user_id: str, maint_id: str, status: str) -> bool:
        allowed = ["open", "in_progress", "completed", "cancelled"]
        if status not in allowed:
            return False
        with self._get_conn() as conn:
            cursor = conn.cursor()
            completed_date = datetime.now().isoformat() if status == "completed" else None
            cursor.execute("""
                UPDATE maintenance SET status = ?, completed_date = ?
                WHERE id = ? AND property_id IN (SELECT id FROM properties WHERE user_id = ?)
            """, (status, completed_date, maint_id, user_id))
            conn.commit()
            return cursor.rowcount > 0

    # ==================== EXPENSES ====================
    def add_expense(self, user_id: str, property_id: str, category: str,
                    amount: float, expense_date: str, description: str = None,
                    vendor: str = None) -> Dict:
        expense_id = str(uuid.uuid4())[:8]
        with self._get_conn() as conn:
            cursor = conn.cursor()
            cursor.execute("""
                INSERT INTO property_expenses (id, property_id, category, amount, expense_date, description, vendor)
                VALUES (?, ?, ?, ?, ?, ?, ?)
            """, (expense_id, property_id, category, amount, expense_date, description, vendor))
            conn.commit()
        return {"id": expense_id, "message": f"Expense of R{amount:.2f} recorded"}

    def get_expenses(self, user_id: str, property_id: str = None) -> List[Dict]:
        with self._get_conn() as conn:
            cursor = conn.cursor()
            if property_id:
                cursor.execute("""
                    SELECT e.id, e.category, e.amount, e.expense_date, e.description, e.vendor, p.name
                    FROM property_expenses e
                    JOIN properties p ON e.property_id = p.id
                    WHERE p.user_id = ? AND e.property_id = ?
                    ORDER BY e.expense_date DESC
                """, (user_id, property_id))
            else:
                cursor.execute("""
                    SELECT e.id, e.category, e.amount, e.expense_date, e.description, e.vendor, p.name
                    FROM property_expenses e
                    JOIN properties p ON e.property_id = p.id
                    WHERE p.user_id = ?
                    ORDER BY e.expense_date DESC
                """, (user_id,))
            rows = cursor.fetchall()
        return [{
            "id": r[0], "category": r[1], "amount": r[2], "date": r[3],
            "description": r[4], "vendor": r[5], "property": r[6]
        } for r in rows]

    # ==================== PORTFOLIO SUMMARY ====================
    def get_portfolio_summary(self, user_id: str) -> Dict:
        with self._get_conn() as conn:
            cursor = conn.cursor()
            # Property count
            cursor.execute("SELECT COUNT(*) FROM properties WHERE user_id = ?", (user_id,))
            property_count = cursor.fetchone()[0]

            # Total property value
            cursor.execute("SELECT SUM(current_value) FROM properties WHERE user_id = ?", (user_id,))
            total_value = cursor.fetchone()[0] or 0

            # Total monthly rent
            cursor.execute("""
                SELECT SUM(monthly_rent) FROM tenants
                WHERE property_id IN (SELECT id FROM properties WHERE user_id = ?)
            """, (user_id,))
            monthly_rent = cursor.fetchone()[0] or 0

            # Vacant properties (properties with no active tenant)
            cursor.execute("""
                SELECT COUNT(*) FROM properties p
                WHERE p.user_id = ?
                AND NOT EXISTS (
                    SELECT 1 FROM tenants t
                    WHERE t.property_id = p.id
                    AND (t.lease_end IS NULL OR t.lease_end >= date('now'))
                )
            """, (user_id,))
            vacant = cursor.fetchone()[0] or 0

            # Total expenses last 12 months
            cursor.execute("""
                SELECT SUM(amount) FROM property_expenses e
                JOIN properties p ON e.property_id = p.id
                WHERE p.user_id = ? AND e.expense_date >= date('now', '-1 year')
            """, (user_id,))
            annual_expenses = cursor.fetchone()[0] or 0

            return {
                "property_count": property_count,
                "total_value": total_value,
                "monthly_rent": monthly_rent,
                "annual_rent": monthly_rent * 12,
                "vacant_properties": vacant,
                "annual_expenses": annual_expenses,
                "net_operating_income": (monthly_rent * 12) - annual_expenses,
                "cap_rate": ((monthly_rent * 12 - annual_expenses) / total_value * 100) if total_value > 0 else 0,
                "note": "Vacant_properties counts properties with no active tenant (v1.0 limitation)"
            }

    # ==================== DELETE ALL ====================
    def delete_all_data(self, user_id: str, confirm: bool = False) -> Dict:
        if not confirm:
            return {"error": "Delete all requires confirm=True"}
        with self._get_conn() as conn:
            cursor = conn.cursor()
            # Get property IDs
            cursor.execute("SELECT id FROM properties WHERE user_id = ?", (user_id,))
            prop_ids = [r[0] for r in cursor.fetchall()]

            # Delete related records
            for pid in prop_ids:
                cursor.execute("DELETE FROM rent_payments WHERE property_id = ?", (pid,))
                cursor.execute("DELETE FROM maintenance WHERE property_id = ?", (pid,))
                cursor.execute("DELETE FROM property_expenses WHERE property_id = ?", (pid,))
                cursor.execute("DELETE FROM tenants WHERE property_id = ?", (pid,))

            cursor.execute("DELETE FROM properties WHERE user_id = ?", (user_id,))
            deleted = cursor.rowcount
            conn.commit()
        return {"deleted": deleted, "message": f"Deleted {deleted} properties and all related records"}

db = DominionDB(config.DB_PATH)

# ══════════════════════════════════════════════════════════════
# PYDANTIC MODELS
# ══════════════════════════════════════════════════════════════

class AddPropertyRequest(BaseModel):
    name: str = Field(..., min_length=1, max_length=200)
    address: Optional[str] = Field(None, max_length=500)
    property_type: Optional[str] = Field(None, max_length=50)
    bedrooms: Optional[int] = Field(None, ge=0, le=20)
    bathrooms: Optional[int] = Field(None, ge=0, le=20)
    square_meters: Optional[float] = Field(None, gt=0)
    purchase_price: Optional[float] = Field(None, gt=0)
    current_value: Optional[float] = Field(None, gt=0)
    purchase_date: Optional[str] = Field(None, pattern=r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}")

class UpdatePropertyRequest(BaseModel):
    name: Optional[str] = Field(None, min_length=1, max_length=200)
    address: Optional[str] = Field(None, max_length=500)
    property_type: Optional[str] = Field(None, max_length=50)
    bedrooms: Optional[int] = Field(None, ge=0, le=20)
    bathrooms: Optional[int] = Field(None, ge=0, le=20)
    square_meters: Optional[float] = Field(None, gt=0)
    purchase_price: Optional[float] = Field(None, gt=0)
    current_value: Optional[float] = Field(None, gt=0)
    purchase_date: Optional[str] = Field(None, pattern=r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}")

class AddTenantRequest(BaseModel):
    property_id: str = Field(..., min_length=1)
    name: str = Field(..., min_length=1, max_length=200)
    email: Optional[str] = Field(None, max_length=100)
    phone: Optional[str] = Field(None, max_length=50)
    id_number: Optional[str] = Field(None, max_length=50)
    lease_start: Optional[str] = Field(None, pattern=r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}")
    lease_end: Optional[str] = Field(None, pattern=r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}")
    monthly_rent: Optional[float] = Field(None, gt=0)
    deposit_amount: Optional[float] = Field(None, gt=0)

class AddRentPaymentRequest(BaseModel):
    property_id: str = Field(..., min_length=1)
    tenant_id: str = Field(..., min_length=1)
    amount: float = Field(..., gt=0)
    payment_date: str = Field(..., pattern=r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}")
    month: int = Field(..., ge=1, le=12)
    year: int = Field(..., ge=2020, le=2030)
    payment_method: Optional[str] = Field(None, max_length=50)
    reference: Optional[str] = Field(None, max_length=100)

class AddMaintenanceRequest(BaseModel):
    property_id: str = Field(..., min_length=1)
    description: str = Field(..., min_length=1, max_length=500)
    tenant_id: Optional[str] = Field(None, min_length=1)
    priority: str = Field("medium", pattern="^(low|medium|high|emergency)$")
    cost: Optional[float] = Field(None, gt=0)

class AddExpenseRequest(BaseModel):
    property_id: str = Field(..., min_length=1)
    category: str = Field(..., min_length=1, max_length=50)
    amount: float = Field(..., gt=0)
    expense_date: str = Field(..., pattern=r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}")
    description: Optional[str] = Field(None, max_length=500)
    vendor: Optional[str] = Field(None, max_length=100)

# FIXED: Separate model for delete_property
class DeletePropertyRequest(BaseModel):
    property_id: str = Field(..., min_length=1)
    confirm: bool = Field(False, description="Must be true to delete")

class DeleteAllRequest(BaseModel):
    confirm: bool = Field(False, description="Must be true to delete all data")

# ══════════════════════════════════════════════════════════════
# AUTH
# ══════════════════════════════════════════════════════════════

async def get_current_user(authorization: str = Header(default="")) -> str:
    if not authorization:
        raise HTTPException(status_code=401, detail="Authorization header required")

    if authorization.startswith("Bearer "):
        token = authorization[7:]
        if not config.JWT_SECRET:
            raise HTTPException(status_code=401, detail="JWT not configured")
        try:
            payload = jwt.decode(token, config.JWT_SECRET, algorithms=["HS256"])
            user_id = payload.get("sub")
            if not user_id:
                raise HTTPException(status_code=401, detail="Invalid token: missing subject")
            return user_id
        except jwt.ExpiredSignatureError:
            raise HTTPException(status_code=401, detail="Token expired")
        except jwt.InvalidTokenError as e:
            raise HTTPException(status_code=401, detail=f"Invalid token: {e}")
    else:
        if not config.API_KEY:
            raise HTTPException(status_code=401, detail="API key not configured")
        if not hmac.compare_digest(authorization, config.API_KEY):
            raise HTTPException(status_code=401, detail="Invalid API key")
        return "api_user"

# ══════════════════════════════════════════════════════════════
# MCP TOOL IMPLEMENTATIONS
# ══════════════════════════════════════════════════════════════

async def tool_add_property(user_id: str, name: str, **kwargs) -> Dict:
    return db.add_property(user_id, name, **kwargs)

async def tool_get_properties(user_id: str) -> Dict:
    return {"properties": db.get_properties(user_id)}

async def tool_get_property(user_id: str, property_id: str) -> Dict:
    prop = db.get_property(user_id, property_id)
    if not prop:
        return {"error": "Property not found"}
    return prop

async def tool_update_property(user_id: str, property_id: str, **kwargs) -> Dict:
    updated = db.update_property(user_id, property_id, **kwargs)
    if not updated:
        return {"error": "Property not found or no changes"}
    return {"message": "Property updated", "property_id": property_id}

async def tool_delete_property(user_id: str, property_id: str, confirm: bool = False) -> Dict:
    return db.delete_property(user_id, property_id, confirm)

async def tool_add_tenant(user_id: str, property_id: str, name: str, **kwargs) -> Dict:
    return db.add_tenant(user_id, property_id, name, **kwargs)

async def tool_get_tenants(user_id: str, property_id: str = None) -> Dict:
    return {"tenants": db.get_tenants(user_id, property_id)}

async def tool_update_tenant(user_id: str, tenant_id: str, **kwargs) -> Dict:
    updated = db.update_tenant(user_id, tenant_id, **kwargs)
    if not updated:
        return {"error": "Tenant not found or no changes"}
    return {"message": "Tenant updated", "tenant_id": tenant_id}

async def tool_record_rent_payment(user_id: str, property_id: str, tenant_id: str,
                                    amount: float, payment_date: str, month: int, year: int,
                                    payment_method: str = None, reference: str = None) -> Dict:
    return db.record_rent_payment(user_id, property_id, tenant_id, amount, payment_date,
                                   month, year, payment_method, reference)

async def tool_get_rent_payments(user_id: str, property_id: str = None, tenant_id: str = None) -> Dict:
    return {"payments": db.get_rent_payments(user_id, property_id, tenant_id)}

async def tool_add_maintenance(user_id: str, property_id: str, description: str,
                                tenant_id: str = None, priority: str = "medium",
                                cost: float = None) -> Dict:
    return db.add_maintenance(user_id, property_id, description, tenant_id, priority, cost)

async def tool_get_maintenance(user_id: str, property_id: str = None, status: str = None) -> Dict:
    return {"maintenance": db.get_maintenance(user_id, property_id, status)}

async def tool_update_maintenance_status(user_id: str, maint_id: str, status: str) -> Dict:
    updated = db.update_maintenance_status(user_id, maint_id, status)
    if not updated:
        return {"error": "Maintenance request not found"}
    return {"message": f"Maintenance status updated to {status}", "id": maint_id}

async def tool_add_expense(user_id: str, property_id: str, category: str,
                            amount: float, expense_date: str, description: str = None,
                            vendor: str = None) -> Dict:
    return db.add_expense(user_id, property_id, category, amount, expense_date, description, vendor)

async def tool_get_expenses(user_id: str, property_id: str = None) -> Dict:
    return {"expenses": db.get_expenses(user_id, property_id)}

async def tool_get_portfolio_summary(user_id: str) -> Dict:
    return db.get_portfolio_summary(user_id)

async def tool_delete_all_data(user_id: str, confirm: bool = False) -> Dict:
    return db.delete_all_data(user_id, confirm)

# ══════════════════════════════════════════════════════════════
# TOOL REGISTRY
# ══════════════════════════════════════════════════════════════

TOOLS = {
    "add_property": {
        "name": "add_property",
        "description": "Add a new property to the portfolio",
        "inputSchema": {
            "type": "object",
            "properties": {
                "name": {"type": "string"},
                "address": {"type": "string"},
                "property_type": {"type": "string"},
                "bedrooms": {"type": "integer"},
                "bathrooms": {"type": "integer"},
                "square_meters": {"type": "number"},
                "purchase_price": {"type": "number"},
                "current_value": {"type": "number"},
                "purchase_date": {"type": "string"}
            },
            "required": ["name"]
        },
        "handler": tool_add_property
    },
    "get_properties": {
        "name": "get_properties",
        "description": "Get all properties in the portfolio",
        "inputSchema": {"type": "object", "properties": {}},
        "handler": tool_get_properties
    },
    "get_property": {
        "name": "get_property",
        "description": "Get a specific property by ID",
        "inputSchema": {"type": "object", "properties": {"property_id": {"type": "string"}}, "required": ["property_id"]},
        "handler": tool_get_property
    },
    "update_property": {
        "name": "update_property",
        "description": "Update property details",
        "inputSchema": {"type": "object", "properties": {"property_id": {"type": "string"}}, "required": ["property_id"]},
        "handler": tool_update_property
    },
    "delete_property": {
        "name": "delete_property",
        "description": "Delete a property and all related records. Requires confirm=true",
        "inputSchema": {"type": "object", "properties": {"property_id": {"type": "string"}, "confirm": {"type": "boolean", "default": False}}, "required": ["property_id", "confirm"]},
        "handler": tool_delete_property
    },
    "add_tenant": {
        "name": "add_tenant",
        "description": "Add a tenant to a property",
        "inputSchema": {
            "type": "object",
            "properties": {
                "property_id": {"type": "string"},
                "name": {"type": "string"},
                "email": {"type": "string"},
                "phone": {"type": "string"},
                "lease_start": {"type": "string"},
                "lease_end": {"type": "string"},
                "monthly_rent": {"type": "number"},
                "deposit_amount": {"type": "number"}
            },
            "required": ["property_id", "name"]
        },
        "handler": tool_add_tenant
    },
    "get_tenants": {
        "name": "get_tenants",
        "description": "Get all tenants (optionally filtered by property)",
        "inputSchema": {"type": "object", "properties": {"property_id": {"type": "string"}}},
        "handler": tool_get_tenants
    },
    "update_tenant": {
        "name": "update_tenant",
        "description": "Update tenant details",
        "inputSchema": {"type": "object", "properties": {"tenant_id": {"type": "string"}}, "required": ["tenant_id"]},
        "handler": tool_update_tenant
    },
    "record_rent_payment": {
        "name": "record_rent_payment",
        "description": "Record a rent payment",
        "inputSchema": {
            "type": "object",
            "properties": {
                "property_id": {"type": "string"},
                "tenant_id": {"type": "string"},
                "amount": {"type": "number"},
                "payment_date": {"type": "string"},
                "month": {"type": "integer"},
                "year": {"type": "integer"},
                "payment_method": {"type": "string"},
                "reference": {"type": "string"}
            },
            "required": ["property_id", "tenant_id", "amount", "payment_date", "month", "year"]
        },
        "handler": tool_record_rent_payment
    },
    "get_rent_payments": {
        "name": "get_rent_payments",
        "description": "Get rent payments (optionally filtered by property or tenant)",
        "inputSchema": {"type": "object", "properties": {"property_id": {"type": "string"}, "tenant_id": {"type": "string"}}},
        "handler": tool_get_rent_payments
    },
    "add_maintenance": {
        "name": "add_maintenance",
        "description": "Create a maintenance request",
        "inputSchema": {
            "type": "object",
            "properties": {
                "property_id": {"type": "string"},
                "description": {"type": "string"},
                "tenant_id": {"type": "string"},
                "priority": {"type": "string", "enum": ["low", "medium", "high", "emergency"]},
                "cost": {"type": "number"}
            },
            "required": ["property_id", "description"]
        },
        "handler": tool_add_maintenance
    },
    "get_maintenance": {
        "name": "get_maintenance",
        "description": "Get maintenance requests (optionally filtered by property or status)",
        "inputSchema": {"type": "object", "properties": {"property_id": {"type": "string"}, "status": {"type": "string"}}},
        "handler": tool_get_maintenance
    },
    "update_maintenance_status": {
        "name": "update_maintenance_status",
        "description": "Update maintenance request status",
        "inputSchema": {"type": "object", "properties": {"maint_id": {"type": "string"}, "status": {"type": "string"}}, "required": ["maint_id", "status"]},
        "handler": tool_update_maintenance_status
    },
    "add_expense": {
        "name": "add_expense",
        "description": "Record a property expense",
        "inputSchema": {
            "type": "object",
            "properties": {
                "property_id": {"type": "string"},
                "category": {"type": "string"},
                "amount": {"type": "number"},
                "expense_date": {"type": "string"},
                "description": {"type": "string"},
                "vendor": {"type": "string"}
            },
            "required": ["property_id", "category", "amount", "expense_date"]
        },
        "handler": tool_add_expense
    },
    "get_expenses": {
        "name": "get_expenses",
        "description": "Get property expenses (optionally filtered by property)",
        "inputSchema": {"type": "object", "properties": {"property_id": {"type": "string"}}},
        "handler": tool_get_expenses
    },
    "get_portfolio_summary": {
        "name": "get_portfolio_summary",
        "description": "Get portfolio summary with total value, monthly rent, cap rate, and vacancy",
        "inputSchema": {"type": "object", "properties": {}},
        "handler": tool_get_portfolio_summary
    },
    "delete_all_data": {
        "name": "delete_all_data",
        "description": "Delete ALL property data for this user. Requires confirm=true",
        "inputSchema": {"type": "object", "properties": {"confirm": {"type": "boolean", "default": False}}, "required": ["confirm"]},
        "handler": tool_delete_all_data
    }
}

# ══════════════════════════════════════════════════════════════
# MCP MESSAGE HANDLER
# ══════════════════════════════════════════════════════════════

async def handle_mcp_message(message: Dict, user_id: str) -> Dict:
    msg_id = message.get("id")
    method = message.get("method", "")
    params = message.get("params", {})

    def ok(result):
        return {"jsonrpc": "2.0", "id": msg_id, "result": result}

    def err(code, msg, data=None):
        error = {"code": code, "message": msg}
        if data:
            error["data"] = data
        return {"jsonrpc": "2.0", "id": msg_id, "error": error}

    try:
        if method == "initialize":
            return ok({
                "protocolVersion": config.PROTOCOL_VERSION,
                "capabilities": {"tools": {}, "resources": {}, "prompts": {}},
                "serverInfo": {"name": config.SERVER_NAME, "version": config.SERVER_VERSION, "vendor": config.VENDOR}
            })
        elif method in ("initialized", "ping"):
            return ok({})
        elif method == "tools/list":
            return ok({"tools": [{"name": t["name"], "description": t["description"], "inputSchema": t["inputSchema"]} for t in TOOLS.values()]})
        elif method == "tools/call":
            tool_name = params.get("name")
            tool_args = params.get("arguments", {})

            if tool_name not in TOOLS:
                return err(-32601, f"Tool not found: {tool_name}")

            try:
                if tool_name == "add_property":
                    validated = AddPropertyRequest(**tool_args)
                    args = validated.model_dump()
                elif tool_name == "update_property":
                    validated = UpdatePropertyRequest(**tool_args)
                    args = validated.model_dump()
                elif tool_name == "add_tenant":
                    validated = AddTenantRequest(**tool_args)
                    args = validated.model_dump()
                elif tool_name == "record_rent_payment":
                    validated = AddRentPaymentRequest(**tool_args)
                    args = validated.model_dump()
                elif tool_name == "add_maintenance":
                    validated = AddMaintenanceRequest(**tool_args)
                    args = validated.model_dump()
                elif tool_name == "add_expense":
                    validated = AddExpenseRequest(**tool_args)
                    args = validated.model_dump()
                elif tool_name == "delete_property":
                    validated = DeletePropertyRequest(**tool_args)
                    args = validated.model_dump()
                elif tool_name == "delete_all_data":
                    validated = DeleteAllRequest(**tool_args)
                    args = validated.model_dump()
                else:
                    args = tool_args
            except Exception as e:
                return err(-32602, f"Invalid arguments: {e}")

            tool_limit = config.RATE_LIMIT_WRITE if tool_name in ["add_property", "delete_property", "add_tenant", "record_rent_payment", "add_maintenance", "add_expense", "delete_all_data"] else config.RATE_LIMIT_DEFAULT
            key = rate_limiter.get_key(user_id, tool_name)
            allowed, _ = await rate_limiter.check(key, tool_limit)
            if not allowed:
                return err(-32000, "Rate limit exceeded")

            result = await TOOLS[tool_name]["handler"](user_id, **args)
            return ok({
                "content": [{"type": "text", "text": json.dumps(result, indent=2)}],
                "isError": "error" in result
            })
        else:
            return err(-32601, f"Method not found: {method}")
    except Exception as e:
        log.error(f"MCP handler error: {e}", exc_info=True)
        return err(-32603, "Internal error", {"detail": str(e)})

# ══════════════════════════════════════════════════════════════
# FASTAPI APP
# ══════════════════════════════════════════════════════════════

@asynccontextmanager
async def lifespan(app: FastAPI):
    await rate_limiter.connect()
    log.info(f"{config.DISPLAY_NAME} v{config.SERVER_VERSION} ready")
    yield
    log.info(f"{config.DISPLAY_NAME} shutting down")

app = FastAPI(title=config.DISPLAY_NAME, version=config.SERVER_VERSION, lifespan=lifespan)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_credentials=True, allow_methods=["*"], allow_headers=["*"])

@app.get("/health")
async def health():
    return {"status": "online", "service": config.DISPLAY_NAME, "version": config.SERVER_VERSION, "vendor": config.VENDOR}

@app.get("/")
async def root():
    return {"name": config.DISPLAY_NAME, "version": config.SERVER_VERSION, "vendor": config.VENDOR, "tools": list(TOOLS.keys())}

@app.post("/mcp")
async def mcp_endpoint(request: Request, user_id: str = Depends(get_current_user)):
    client_id = request.client.host if request.client else "unknown"
    allowed, _ = await rate_limiter.check(rate_limiter.get_key(client_id, "mcp"), config.RATE_LIMIT_DEFAULT)
    if not allowed:
        raise HTTPException(status_code=429, detail="Rate limit exceeded")
    try:
        body = await request.json()
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid JSON")
    response = await handle_mcp_message(body, user_id)
    return JSONResponse(content=response)

# ══════════════════════════════════════════════════════════════
# STDIO TRANSPORT
# ══════════════════════════════════════════════════════════════

async def run_stdio():
    log.info(f"{config.DISPLAY_NAME} — stdio mode")
    await rate_limiter.connect()

    user_id = os.getenv("DOMINION_DEFAULT_USER")
    if not user_id:
        log.error("DOMINION_DEFAULT_USER not set for stdio mode")
        sys.exit(1)

    loop = asyncio.get_event_loop()
    reader = asyncio.StreamReader()
    protocol = asyncio.StreamReaderProtocol(reader)
    await loop.connect_read_pipe(lambda: protocol, sys.stdin)

    while True:
        try:
            line = await reader.readline()
            if not line:
                break
            line = line.strip()
            if not line:
                continue
            try:
                message = json.loads(line)
            except json.JSONDecodeError as e:
                error_resp = {"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": f"Parse error: {e}"}}
                sys.stdout.write(json.dumps(error_resp) + "\n")
                sys.stdout.flush()
                continue
            response = await handle_mcp_message(message, user_id)
            sys.stdout.write(json.dumps(response) + "\n")
            sys.stdout.flush()
        except asyncio.CancelledError:
            break
        except Exception as e:
            error_resp = {"jsonrpc": "2.0", "id": None, "error": {"code": -32603, "message": str(e)}}
            sys.stdout.write(json.dumps(error_resp) + "\n")
            sys.stdout.flush()

# ══════════════════════════════════════════════════════════════
# ENTRY POINT
# ══════════════════════════════════════════════════════════════

def main():
    try:
        config.validate()
    except ValueError as e:
        print(f"ERROR: {e}")
        sys.exit(1)

    args = sys.argv[1:]

    if "--stdio" in args:
        asyncio.run(run_stdio())
    else:
        port = config.PORT
        for i, arg in enumerate(args):
            if arg == "--port" and i + 1 < len(args):
                port = int(args[i + 1])

        print(f"\n{'='*60}")
        print(f"  {config.DISPLAY_NAME} MCP v{config.SERVER_VERSION}")
        print(f"  {config.VENDOR}")
        print(f"{'='*60}")
        print(f"  HTTP:      http://0.0.0.0:{port}")
        print(f"  MCP:       http://0.0.0.0:{port}/mcp")
        print(f"  Health:    http://0.0.0.0:{port}/health")
        print(f"  Tools:     {', '.join(TOOLS.keys())}")
        print(f"  Features:  Property portfolio management")
        print(f"             Tenant management")
        print(f"             Rent collection tracking")
        print(f"             Maintenance requests")
        print(f"             Property expenses")
        print(f"             Portfolio summary (cap rate, NOI, vacancy)")
        print(f"             SQLite WAL mode")
        print(f"             Confirm required for delete")
        print(f"{'='*60}\n")

        uvicorn.run(app, host=config.HOST, port=port, log_level="info")

if __name__ == "__main__":
    main()