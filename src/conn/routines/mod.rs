use futures_core::future::BoxFuture;

use crate::Conn;

pub use self::{
    change_user::*, cursor::*, exec::*, next_set::*, ping::*, prepare::*, query::*, reset::*,
};

mod change_user;
mod cursor;
mod exec;
mod next_set;
mod ping;
mod prepare;
mod query;
mod reset;

mod helpers;

#[cfg(test)]
mod metadata_bounds;

/// Connection will be broken if this operation isn't finished.
pub trait Routine<T> {
    fn call<'a>(self, conn: &'a mut Conn) -> BoxFuture<'a, crate::Result<T>>
    where
        Self: 'a;
}
