"""Shared naming and project quota for manual and automated personal links."""

OFFER_TOTAL_LINKS_LIMIT = 50


def build_invite_link_name(
    worker_name: str | None, worker_id: int, link_number: int
) -> str:
    suffix = f" {max(int(link_number or 1), 1)}"
    cleaned = "".join(
        c for c in str(worker_name or "") if c.isalnum() or c in (" ", "-", "_")
    ).strip()
    fallback = f"Traffer{int(worker_id)}"
    limit = max(1, 32 - len(suffix))
    base = (cleaned or fallback)[:limit].rstrip() or fallback[:limit]
    return f"{base}{suffix}"[:32]
