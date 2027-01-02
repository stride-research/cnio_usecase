"""Execution plumbing for main.py and pipeline.py, kept apart from the science in stages/.

Parent-only: a Dragon worker cannot import these (they are loose source files, not an installed
package; see tests/test_no_module_capture.py).
"""
