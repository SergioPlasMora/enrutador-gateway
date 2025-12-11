2025-12-11 10:00:12.770 | 
2025-12-11 10:00:12.770 | A module that was compiled using NumPy 1.x cannot be run in
2025-12-11 10:00:12.770 | NumPy 2.3.5 as it may crash. To support both 1.x and 2.x
2025-12-11 10:00:12.770 | versions of NumPy, modules must be compiled with NumPy 2.0.
2025-12-11 10:00:12.770 | Some module may need to rebuild instead e.g. with 'pybind11>=2.12'.
2025-12-11 10:00:12.770 | 
2025-12-11 10:00:12.770 | If you are a user of the module, the easiest solution will be to
2025-12-11 10:00:12.770 | downgrade to 'numpy<2' or try to upgrade the affected module.
2025-12-11 10:00:12.770 | We expect that some modules will need time to support NumPy 2.
2025-12-11 10:00:12.770 | 
2025-12-11 10:00:12.770 | Traceback (most recent call last):  File "<frozen runpy>", line 198, in _run_module_as_main
2025-12-11 10:00:12.770 |   File "<frozen runpy>", line 88, in _run_code
2025-12-11 10:00:12.770 |   File "/app/app/main.py", line 14, in <module>
2025-12-11 10:00:12.770 |     from .flight_server import start_flight_server_thread
2025-12-11 10:00:12.770 |   File "/app/app/flight_server.py", line 12, in <module>
2025-12-11 10:00:12.770 |     import pyarrow as pa
2025-12-11 10:00:12.770 |   File "/usr/local/lib/python3.11/site-packages/pyarrow/__init__.py", line 65, in <module>
2025-12-11 10:00:12.770 |     import pyarrow.lib as _lib
2025-12-11 10:00:12.770 | AttributeError: _ARRAY_API not found
2025-12-11 10:00:12.771 | Traceback (most recent call last):
2025-12-11 10:00:12.771 |   File "<frozen runpy>", line 198, in _run_module_as_main
2025-12-11 10:00:12.771 |   File "<frozen runpy>", line 88, in _run_code
2025-12-11 10:00:12.771 |   File "/app/app/main.py", line 14, in <module>
2025-12-11 10:00:12.771 |     from .flight_server import start_flight_server_thread
2025-12-11 10:00:12.771 |   File "/app/app/flight_server.py", line 12, in <module>
2025-12-11 10:00:12.771 |     import pyarrow as pa
2025-12-11 10:00:12.771 |   File "/usr/local/lib/python3.11/site-packages/pyarrow/__init__.py", line 65, in <module>
2025-12-11 10:00:12.771 |     import pyarrow.lib as _lib
2025-12-11 10:00:12.771 |   File "pyarrow/lib.pyx", line 36, in init pyarrow.lib
2025-12-11 10:00:12.771 | ImportError: numpy.core.multiarray failed to import