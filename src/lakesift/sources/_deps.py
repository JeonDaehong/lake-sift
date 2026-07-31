# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 JeonDaehong
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Lazy optional-dependency import helper shared by the source adapters.

Iceberg/Delta support ships behind pip extras, so the adapters import their backend
only when actually used. This centralizes that check and the "how to install it"
error message.
"""

from __future__ import annotations

import importlib


def require(module: str, extra: str) -> None:
    """Ensure optional dependency `module` is importable, else raise a helpful error.

    `module` is the import name (e.g. "pyiceberg"); `extra` is the pip extra that
    installs it (e.g. "iceberg" -> `pip install "lake-sift[iceberg]"`).
    """
    try:
        importlib.import_module(module)
    except ImportError as e:  # pragma: no cover - only without the optional dep installed
        raise ImportError(
            f'The {extra.capitalize()} source requires {module}: '
            f'pip install "lake-sift[{extra}]"'
        ) from e
