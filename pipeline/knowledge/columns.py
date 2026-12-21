"""The ServiceNow weekly export layout: one definition for the generator, the ITSM mock,
the PDF renderer and the PDF parser (dependency-free so the mock image can import it)."""

from __future__ import annotations

EXPORT_COLUMNS = [
    "Number",
    "Severity",
    "Active",
    "Short Description",
    "Description",
    "Updated",
    "Created",
    "Close code",
    "Comments and Work notes",
    "Steps taken to resolve the issue",
    "Root Cause Category",
]

# Closures that say nothing about a root cause; the parser drops them.
JUNK_CLOSE_CODES = ["Duplicate", "Auto Closure", "Incident Raised in Error"]

# Display label (export) <-> slug (models.Category).
CATEGORY_LABELS = {
    "data_issue": "Data Issue",
    "schema_change": "Schema Change",
    "resource_limits": "Resource Limits",
    "code_defect": "Code Defect",
    "dependency_outage": "Dependency Outage",
    "access_permissions": "Access Permissions",
    "platform_infra": "Platform/Infra",
}
CATEGORY_SLUGS = {label.lower(): slug for slug, label in CATEGORY_LABELS.items()}

TIMESTAMP_FORMAT = "%Y-%m-%d %H:%M:%S"  # ServiceNow sys_created_on / sys_updated_on (UTC)

# First characters of every work note the copilot writes. The parser drops such entries, so
# an AI suggestion can't enter the knowledge base as a confirmed root cause.
AI_NOTE_MARKER = "[AI-SUGGESTION]"
AI_NOTE_MARKERS = (AI_NOTE_MARKER, "[u_ai_suggested_rca]")
