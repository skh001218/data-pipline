"""User PostgreSQL egress entry point for profile-local relay wrappers."""

from .policy import start_user_egress

__all__ = ["start_user_egress"]
