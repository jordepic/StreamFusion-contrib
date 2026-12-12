use arrow::array::{ArrayRef, Float32Array, Float64Array};
use arrow::datatypes::DataType;
use datafusion::common::{
    cast::{as_float32_array, as_float64_array},
    DataFusionError, Result,
};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use std::sync::Arc;
use streamfusion_bridge::flink_text::{parse_flink_decimal, parse_java_big_decimal};
use streamfusion_bridge::FlinkException;

pub(crate) fn function(position: i32, truncate: bool, enhanced_npe: bool) -> ScalarUDF {
    ScalarUDF::new_from_impl(FloatingRound {
        signature: Signature::uniform(
            1,
            vec![DataType::Float32, DataType::Float64],
            Volatility::Immutable,
        ),
        position,
        truncate,
        enhanced_npe,
    })
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct FloatingRound {
    signature: Signature,
    position: i32,
    truncate: bool,
    enhanced_npe: bool,
}

impl FloatingRound {
    fn evaluate<T: std::str::FromStr>(
        &self,
        value: f64,
        buffer: &mut Vec<u8>,
        original: impl FnOnce() -> T,
        from_double: impl FnOnce(f64) -> T,
    ) -> Result<T> {
        // The released FLOAT helpers widen to double before BigDecimal.valueOf.
        let text = super::floating_text::decimal_spelling(value, buffer)?;
        if self.truncate {
            let value = parse_flink_decimal(text, 38, 18)
                .expect("finite Java double fits the BigDecimal parser")
                .ok_or_else(|| {
                    let message = if self.enhanced_npe {
                        "Cannot invoke \"org.apache.flink.table.data.DecimalData.scale()\" because \"b0\" is null".into()
                    } else {
                        String::new()
                    };
                    DataFusionError::External(Box::new(FlinkException::null_pointer(message)))
                })?;
            let target_scale = self.position.min(18);
            let digits = 18 - target_scale;
            let unscaled = if digits > 38 {
                0
            } else {
                value / 10i128.pow(digits as u32)
            };
            // TRUNCATE returns DecimalData.doubleValue before narrowing to FLOAT.
            let decimal = format!("{unscaled}e{}", -target_scale);
            return Ok(from_double(
                decimal.parse().expect("valid truncated decimal"),
            ));
        }

        let (unscaled, scale) = parse_java_big_decimal(text).expect("finite Java double decimal");
        let unscaled = i128::try_from(unscaled).expect("Java double significant digits fit i128");
        if unscaled == 0 {
            return Ok(from_double(0.0));
        }
        let digits = scale - i64::from(self.position);
        if digits <= 0 {
            return Ok(original());
        }
        let rounded = if digits > 38 {
            0
        } else {
            let divisor = 10i128.pow(digits as u32);
            let magnitude = (unscaled.abs() + divisor / 2) / divisor;
            magnitude * unscaled.signum()
        };
        let decimal = format!("{rounded}e{}", -self.position);
        Ok(decimal.parse().ok().expect("valid rounded decimal"))
    }

    fn evaluate_array(&self, args: &[ArrayRef]) -> Result<ArrayRef> {
        let input = &args[0];
        let mut buffer = Vec::with_capacity(32);
        if input.data_type() == &DataType::Float32 {
            let output = as_float32_array(input)?
                .iter()
                .map(|value| {
                    value
                        .map(|value| {
                            self.evaluate(value as f64, &mut buffer, || value, |value| value as f32)
                        })
                        .transpose()
                })
                .collect::<Result<Float32Array>>()?;
            Ok(Arc::new(output))
        } else {
            let output = as_float64_array(input)?
                .iter()
                .map(|value| {
                    value
                        .map(|value| self.evaluate(value, &mut buffer, || value, |value| value))
                        .transpose()
                })
                .collect::<Result<Float64Array>>()?;
            Ok(Arc::new(output))
        }
    }
}

impl ScalarUDFImpl for FloatingRound {
    fn name(&self) -> &str {
        if self.truncate {
            "flink_truncate_floating"
        } else {
            "flink_round_floating"
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        Ok(types[0].clone())
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        datafusion::functions::utils::make_scalar_function(|args| self.evaluate_array(args), vec![])(
            &args.args,
        )
    }
}
