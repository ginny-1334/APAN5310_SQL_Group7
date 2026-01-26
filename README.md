# ABC Foodmart Database System

A fully normalized, production-style **relational database system** designed for a multi-location grocery retailer. This project models end-to-end business operations—including inventory, sales, staffing, vendors, promotions, and returns—using PostgreSQL with integrity constraints, triggers, and transaction-safe logic.

The system was built to reflect **real-world retail workflows** while maintaining data consistency, scalability, and analytical readiness.

---

## 🏪 Project Overview

ABC Foodmart is a fictional grocery chain operating multiple store locations. The goal of this project was to design and implement a **robust relational database schema** that supports both daily operations and downstream analytics.

The database enables:

* Accurate tracking of products and inventory across stores
* Management of employees, vendors, and deliveries
* Recording of sales transactions and product returns
* Enforcement of business rules through constraints and triggers

---

## 🧱 Database Design

### Core Design Principles

* **Third Normal Form (3NF)** to eliminate redundancy
* **Strong referential integrity** using primary and foreign keys
* **Business-rule enforcement** via CHECK constraints and triggers
* **Transaction safety** for sales, returns, and inventory updates
* **Inventory Management** Auto triggers

---

## 🔄 Business Logic & Automation

The system includes database-level automation to maintain consistency:

* **Inventory triggers** automatically update stock levels after sales, returns, and deliveries
* **Validation constraints** prevent negative inventory and invalid transactions

All logic is implemented directly in PostgreSQL to ensure reliability independent of application code.

---

## 🛠️ Tech Stack

* **Database**: PostgreSQL
* **Language**: SQL (DDL, DML, Triggers, Functions)
* **Client Tools**: psql / pgAdmin

---

## 📊 Example Use Cases

* Track real-time inventory levels across multiple stores
* Analyze sales performance by product, store, or time period
* Monitor vendor delivery reliability
* Enforce consistent pricing rules
* Support accounting and audit workflows

---

## 👤 Author

**Minkyung Kim (Ginny)**
Columbia University – Applied Analytics

---

## 📄 License

This project was created for academic and portfolio purposes.
