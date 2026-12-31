//! A filter that keeps the rows of changed series and times, looked up for each row.

use std::hash::{Hash, Hasher};
use std::sync::Arc;

use arrow::datatypes::DataType;
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::logical_expr::{
    ColumnarValue, Expr, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::prelude::ident;

use crate::changes::Changes;

/// Whether a row, with its time in column `time`, is in one of the times of `changes` of its series.
pub(crate) fn among(changes: &Arc<Changes>, time: &str) -> Expr {
    let args: Vec<_> = changes.keys().chain([time]).map(ident).collect();
    let (signature, changes) = (Signature::any(args.len(), Volatility::Immutable), Arc::clone(changes));
    ScalarUDF::from(Among { changes, signature }).call(args)
}

/// The changes of `e`, if it is [`among`] some.
pub(super) fn changes_of(e: &Expr) -> Option<&Changes> {
    let Expr::ScalarFunction(f) = e else { return None };
    let among = (f.func.inner().as_ref() as &dyn std::any::Any).downcast_ref::<Among>()?;
    Some(&among.changes)
}

#[derive(Debug)]
struct Among {
    changes: Arc<Changes>,
    signature: Signature,
}

impl PartialEq for Among {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.changes, &other.changes)
    }
}

impl Eq for Among {}

impl Hash for Among {
    fn hash<H: Hasher>(&self, state: &mut H) {
        Arc::as_ptr(&self.changes).hash(state);
    }
}

impl ScalarUDFImpl for Among {
    fn name(&self) -> &'static str {
        "timelake_among"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Boolean)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let columns = ColumnarValue::values_to_arrays(&args.args)?;
        let is_in = self.changes.contain(&columns).map_err(|e| DataFusionError::External(Box::new(e)))?;
        Ok(ColumnarValue::Array(Arc::new(is_in)))
    }
}
