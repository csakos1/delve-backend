"""Projects (PR1): chats that belong together, with a shared memory, shared files and an
instruction - the Delve side of "Projects" in the Chats.

    projects        name, description, icon, colour, the instruction (a project-wide
                    system prompt; `instructions_cloud`: the General chats may get it),
                    defaults for new chats, Local only (nothing of it goes to a cloud
                    model), the bound Notes folder and machine folder, archived
    project_memory  short entries - fact, decision, open, preference, todo - numbered per
                    project (#1, #2, ...): proposed (by the agent, a handoff, the digest)
                    -> accepted | rejected by the user; accepted -> closed with a note
    project_files   uploads, and links to a path on the machine whose copy the app keeps
                    fresh (the backend and the agent cannot read the user's home, D-07);
                    the text of PDF, DOCX and text files is extracted for the agent

A chat (`conversations.project_id`) is in one project or none. The files live in the
project's directory under `DELVE_PROJECTS_DIR` (2750 `delve:agent`, delve-infra D-74),
where the agent reads them. Deleting a project deletes its memory and files; its chats
stay, without a project.
"""

from delve.projects.core import (
    ALWAYS_MAX_CHARS,
    FILE_MAX_BYTES,
    MEMORY_KINDS,
    MEMORY_TEXT_MAX,
    PROJECT_MAX_BYTES,
    ProjectError,
    file_out,
    memory_out,
    project_out,
)
from delve.projects.files import FileStore, extract_text
from delve.projects.service import FileNew, MemoryNew, ProjectService

__all__ = [
    "ALWAYS_MAX_CHARS",
    "FILE_MAX_BYTES",
    "MEMORY_KINDS",
    "MEMORY_TEXT_MAX",
    "PROJECT_MAX_BYTES",
    "FileNew",
    "FileStore",
    "MemoryNew",
    "ProjectError",
    "ProjectService",
    "extract_text",
    "file_out",
    "memory_out",
    "project_out",
]
