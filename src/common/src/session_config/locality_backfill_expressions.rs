// Copyright 2026 RisingWave Labs
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Which computed columns of a projection keep the locality of locality backfill.

use std::fmt::Formatter;
use std::str::FromStr;

#[derive(Copy, Default, Debug, Clone, PartialEq, Eq)]
pub enum LocalityBackfillExpressions {
    /// Any deterministic expression of one column keeps the locality of that column (the
    /// upstream behaviour).
    SingleColumn,

    /// Only the expressions of one column that the planner proves strictly monotone (injective
    /// and keeping the order of the column, or reversing it).
    #[default]
    OrderPreserving,

    /// Only plain column references.
    None,
}

impl FromStr for LocalityBackfillExpressions {
    type Err = &'static str;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        if s.eq_ignore_ascii_case("single_column") {
            Ok(Self::SingleColumn)
        } else if s.eq_ignore_ascii_case("order_preserving") {
            Ok(Self::OrderPreserving)
        } else if s.eq_ignore_ascii_case("none") {
            Ok(Self::None)
        } else {
            Err("expect one of [single_column, order_preserving, none]")
        }
    }
}

impl std::fmt::Display for LocalityBackfillExpressions {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::SingleColumn => write!(f, "single_column"),
            Self::OrderPreserving => write!(f, "order_preserving"),
            Self::None => write!(f, "none"),
        }
    }
}
