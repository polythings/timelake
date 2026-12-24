//! A filter that leaves out many ranges of time: a search in them for each row, where comparisons with each range would
//! make a query slower with every one.

use std::sync::Arc;

use arrow::array::{AsArray, BooleanArray};
use arrow::datatypes::{DataType, TimestampMicrosecondType};
use datafusion::common::plan_datafusion_err;
use datafusion::error::Result as DfResult;
use datafusion::logical_expr::{
    ColumnarValue, Expr, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};

use crate::ranges::{Ranges, contains};

/// Whether `time`, a microsecond timestamp, is in none of the sorted, merged `ranges`.
pub(super) fn outside(time: Expr, ranges: Ranges) -> Expr {
    ScalarUDF::from(Outside { ranges, signature: Signature::any(1, Volatility::Immutable) }).call(vec![time])
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Outside {
    ranges: Ranges,
    signature: Signature,
}

impl ScalarUDFImpl for Outside {
    fn name(&self) -> &'static str {
        "timelake_outside"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Boolean)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let [time] =
            ColumnarValue::values_to_arrays(&args.args)?.try_into().map_err(|_| plan_datafusion_err!("one time"))?;
        let time = time
            .as_primitive_opt::<TimestampMicrosecondType>()
            .ok_or_else(|| plan_datafusion_err!("a microsecond timestamp, not {}", time.data_type()))?;
        let outside = BooleanArray::from_unary(time, |t| !contains(&self.ranges, t));
        Ok(ColumnarValue::Array(Arc::new(outside)))
    }
}
