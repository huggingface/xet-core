use pyo3::conversion::IntoPyObjectExt;
use pyo3::prelude::*;

#[cfg(not(target_family = "wasm"))]
use crate::utils::TemplatedPathBuf;
use crate::utils::{ByteSize, ConfigEnum};

/// Trait for converting config values to/from Python objects.
///
/// Each config field type implements this to provide native Python type mappings:
/// - Numeric types <-> Python int/float
/// - String <-> Python str
/// - bool <-> Python bool
/// - Duration <-> Python str (e.g. ``"500ms"``, ``"1s"``) or ``datetime.timedelta``
/// - ByteSize <-> Python int (bytes)
/// - Option<T> <-> Optional[T]
pub trait PythonConfigValue {
    fn to_python(&self, py: Python<'_>) -> PyResult<Py<PyAny>>;
    fn from_python(obj: &Bound<'_, PyAny>) -> PyResult<Self>
    where
        Self: Sized;

    /// Update the value in place from a Python object. The default delegates to
    /// `from_python`, but types like `ConfigEnum` override this to perform
    /// context-aware validation using the existing value's metadata.
    fn update_from_python(&mut self, obj: &Bound<'_, PyAny>) -> PyResult<()>
    where
        Self: Sized,
    {
        *self = Self::from_python(obj)?;
        Ok(())
    }
}

macro_rules! impl_python_extract {
    ($($ty:ty),+) => {
        $(
            impl PythonConfigValue for $ty {
                fn to_python(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
                    self.into_py_any(py)
                }
                fn from_python(obj: &Bound<'_, PyAny>) -> PyResult<Self> {
                    obj.extract()
                }
            }
        )+
    };
}

impl_python_extract!(usize, u8, u16, u32, u64, isize, i8, i16, i32, i64, f32, f64, bool, String);

impl PythonConfigValue for std::time::Duration {
    fn to_python(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.into_py_any(py)
    }

    fn from_python(obj: &Bound<'_, PyAny>) -> PyResult<Self> {
        // Accept a human-readable string like "500ms", "1s", "2m30s" (see `parse_duration`),
        // or a Python datetime.timedelta (PyO3's native Duration extraction).
        if let Ok(s) = obj.extract::<String>() {
            crate::utils::configuration_utils::parse_duration(&s).map_err(|e| {
                pyo3::exceptions::PyValueError::new_err(format!(
                    "{e}. Expected a duration string like \"500ms\", \"1s\", \"2m30s\" or \"14d\"."
                ))
            })
        } else {
            obj.extract()
        }
    }
}

impl PythonConfigValue for ByteSize {
    fn to_python(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.as_u64().into_py_any(py)
    }

    fn from_python(obj: &Bound<'_, PyAny>) -> PyResult<Self> {
        if let Ok(v) = obj.extract::<u64>() {
            Ok(ByteSize::new(v))
        } else if let Ok(s) = obj.extract::<String>() {
            s.parse::<ByteSize>()
                .map_err(|e| pyo3::exceptions::PyValueError::new_err(format!("Invalid byte size: {e}")))
        } else {
            Err(pyo3::exceptions::PyTypeError::new_err("Expected int (bytes) or string (e.g. '8mb')"))
        }
    }
}

impl<T: PythonConfigValue> PythonConfigValue for Option<T> {
    fn to_python(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        match self {
            Some(v) => v.to_python(py),
            None => Ok(py.None()),
        }
    }

    fn from_python(obj: &Bound<'_, PyAny>) -> PyResult<Self> {
        if obj.is_none() {
            Ok(None)
        } else {
            T::from_python(obj).map(Some)
        }
    }
}

impl PythonConfigValue for ConfigEnum {
    fn to_python(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.as_str().into_py_any(py)
    }

    fn from_python(obj: &Bound<'_, PyAny>) -> PyResult<Self> {
        let s: String = obj.extract()?;
        Ok(ConfigEnum::new_unchecked(s))
    }

    fn update_from_python(&mut self, obj: &Bound<'_, PyAny>) -> PyResult<()> {
        let s: String = obj.extract()?;
        self.try_set(&s).map_err(pyo3::exceptions::PyValueError::new_err)
    }
}

#[cfg(not(target_family = "wasm"))]
impl PythonConfigValue for TemplatedPathBuf {
    fn to_python(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.template_string().into_py_any(py)
    }

    fn from_python(obj: &Bound<'_, PyAny>) -> PyResult<Self> {
        let s: String = obj.extract()?;
        Ok(TemplatedPathBuf::new(s))
    }
}
