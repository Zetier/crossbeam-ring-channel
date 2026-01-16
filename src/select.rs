use std::{
    collections::BTreeMap,
    ptr::NonNull,
    time::{Duration, Instant},
};

use crossbeam_channel::{
    Receiver, RecvError, Select as CbSelect, SelectTimeoutError,
    SelectedOperation as CbSelectedOperation, SendError, Sender, TrySelectError,
};

use crate::RingReceiver;

/// Internal representation of a registered select operation.
#[derive(Debug)]
struct Op {
    kind: OpKind,
    handle: HandleId,
}

/// Stable handle used to identify registered operations.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
struct HandleId(NonNull<()>);

impl HandleId {
    fn of<T>(value: &T) -> Self {
        Self(NonNull::from(value).cast())
    }
}

/// Kind of operation registered with the selector.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
enum OpKind {
    RingRecv,
    CrossbeamRecv,
    CrossbeamSend,
}

/// Selection builder that mirrors crossbeam-channel's `Select` API, but supports ring receivers.
///
/// ```rust
/// use crossbeam_ring_channel::{ring_bounded, Select};
///
/// let (tx, rx) = ring_bounded::<i32>(1);
/// tx.send(5).unwrap();
///
/// let mut sel = Select::new();
/// let idx = sel.recv(&rx);
/// let oper = sel.select();
/// assert_eq!(oper.index(), idx);
/// assert_eq!(oper.recv(&rx).unwrap(), 5);
/// ```
#[derive(Default)]
pub struct Select<'a> {
    inner: CbSelect<'a>,
    ops: BTreeMap<usize, Op>,
}

impl std::fmt::Debug for Select<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Select")
            .field("ops", &self.ops)
            .finish_non_exhaustive()
    }
}

impl<'a> Select<'a> {
    /// Creates an unbiased selector.
    ///
    /// ```rust
    /// use crossbeam_ring_channel::Select;
    /// let _sel = Select::new();
    /// ```
    pub fn new() -> Self {
        Self {
            inner: CbSelect::new(),
            ops: BTreeMap::new(),
        }
    }

    /// Creates a selector that prefers earlier registered operations when multiple are ready.
    ///
    /// ```rust
    /// use crossbeam_ring_channel::Select;
    /// let _sel = Select::new_biased();
    /// ```
    pub fn new_biased() -> Self {
        Self {
            inner: CbSelect::new_biased(),
            ops: BTreeMap::new(),
        }
    }

    /// Registers a receive operation for a ring receiver or crossbeam-channel receiver.
    ///
    /// ```rust
    /// use crossbeam_ring_channel::{ring_bounded, Select};
    ///
    /// let (_tx, rx) = ring_bounded::<i32>(1);
    /// let mut sel = Select::new();
    /// let _ = sel.recv(&rx);
    /// ```
    pub fn recv<T, R>(&mut self, rx: &'a R) -> usize
    where
        R: SelectRecv<'a, T>,
    {
        R::register(self, rx)
    }

    /// Registers a send operation for a crossbeam-channel sender.
    ///
    /// ```rust
    /// use crossbeam_channel::unbounded;
    /// use crossbeam_ring_channel::Select;
    ///
    /// let (tx, _rx) = unbounded::<i32>();
    /// let mut sel = Select::new();
    /// let _ = sel.send(&tx);
    /// ```
    pub fn send<T, S>(&mut self, tx: &'a S) -> usize
    where
        S: SelectSend<'a, T>,
    {
        S::register(self, tx)
    }

    /// Removes a previously registered operation.
    ///
    /// ```rust
    /// use crossbeam_channel::unbounded;
    /// use crossbeam_ring_channel::Select;
    ///
    /// let (s1, r1) = unbounded::<i32>();
    /// let (s2, r2) = unbounded::<i32>();
    ///
    /// let mut sel = Select::new();
    /// let idx1 = sel.recv(&r1);
    /// let idx2 = sel.recv(&r2);
    /// sel.remove(idx2);
    ///
    /// s2.send(2).unwrap();
    /// s1.send(1).unwrap();
    ///
    /// let oper = sel.select();
    /// assert_eq!(oper.index(), idx1);
    /// assert_eq!(oper.recv(&r1).unwrap(), 1);
    /// ```
    pub fn remove(&mut self, index: usize) {
        if !self.ops.contains_key(&index) {
            panic!("no operation with this index");
        }
        self.inner.remove(index);
        self.ops.remove(&index);
    }

    /// Attempts to select without blocking.
    ///
    /// ```rust
    /// use crossbeam_ring_channel::{ring_bounded, Select};
    ///
    /// let (_tx, rx) = ring_bounded::<i32>(1);
    /// let mut sel = Select::new();
    /// let _ = sel.recv(&rx);
    /// assert!(sel.try_select().is_err());
    /// ```
    pub fn try_select(&mut self) -> Result<SelectedOperation<'_>, TrySelectError> {
        let inner = self.inner.try_select()?;
        let op_index = inner.index();
        Ok(SelectedOperation {
            select: self,
            inner,
            op_index,
        })
    }

    /// Blocks until one of the registered operations becomes ready.
    ///
    /// ```rust
    /// use crossbeam_ring_channel::{ring_bounded, Select};
    ///
    /// let (tx, rx) = ring_bounded::<i32>(1);
    /// tx.send(1).unwrap();
    ///
    /// let mut sel = Select::new();
    /// let idx = sel.recv(&rx);
    /// let oper = sel.select();
    /// assert_eq!(oper.index(), idx);
    /// assert_eq!(oper.recv(&rx).unwrap(), 1);
    /// ```
    pub fn select(&mut self) -> SelectedOperation<'_> {
        let inner = self.inner.select();
        let op_index = inner.index();
        SelectedOperation {
            select: self,
            inner,
            op_index,
        }
    }

    /// Blocks until a registered operation is ready or the timeout expires.
    ///
    /// ```rust
    /// use crossbeam_ring_channel::{ring_bounded, Select};
    /// use std::time::Duration;
    ///
    /// let (tx, rx) = ring_bounded::<i32>(1);
    /// tx.send(1).unwrap();
    ///
    /// let mut sel = Select::new();
    /// let _ = sel.recv(&rx);
    /// let oper = sel.select_timeout(Duration::from_secs(1)).unwrap();
    /// assert_eq!(oper.recv(&rx).unwrap(), 1);
    /// ```
    pub fn select_timeout(
        &mut self,
        timeout: Duration,
    ) -> Result<SelectedOperation<'_>, SelectTimeoutError> {
        let inner = self.inner.select_timeout(timeout)?;
        let op_index = inner.index();
        Ok(SelectedOperation {
            select: self,
            inner,
            op_index,
        })
    }

    /// Blocks until a registered operation is ready or the deadline passes.
    ///
    /// ```rust
    /// use crossbeam_ring_channel::{ring_bounded, Select};
    /// use std::time::{Duration, Instant};
    ///
    /// let (tx, rx) = ring_bounded::<i32>(1);
    /// tx.send(1).unwrap();
    ///
    /// let mut sel = Select::new();
    /// let _ = sel.recv(&rx);
    /// let deadline = Instant::now() + Duration::from_secs(1);
    /// let oper = sel.select_deadline(deadline).unwrap();
    /// assert_eq!(oper.recv(&rx).unwrap(), 1);
    /// ```
    pub fn select_deadline(
        &mut self,
        deadline: Instant,
    ) -> Result<SelectedOperation<'_>, SelectTimeoutError> {
        let inner = self.inner.select_deadline(deadline)?;
        let op_index = inner.index();
        Ok(SelectedOperation {
            select: self,
            inner,
            op_index,
        })
    }
}

/// Result of a selection.
///
/// ```rust
/// use crossbeam_ring_channel::{ring_bounded, Select};
///
/// let (tx, rx) = ring_bounded::<i32>(1);
/// tx.send(2).unwrap();
///
/// let mut sel = Select::new();
/// let idx = sel.recv(&rx);
/// let oper = sel.select();
/// assert_eq!(oper.index(), idx);
/// assert_eq!(oper.recv(&rx).unwrap(), 2);
/// ```
pub struct SelectedOperation<'a> {
    select: &'a Select<'a>,
    inner: CbSelectedOperation<'a>,
    op_index: usize,
}

impl std::fmt::Debug for SelectedOperation<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SelectedOperation")
            .field("index", &self.op_index)
            .finish_non_exhaustive()
    }
}

impl<'a> SelectedOperation<'a> {
    /// Returns the index of the selected operation.
    ///
    /// ```rust
    /// use crossbeam_ring_channel::{ring_bounded, Select};
    ///
    /// let (tx, rx) = ring_bounded::<i32>(1);
    /// tx.send(1).unwrap();
    ///
    /// let mut sel = Select::new();
    /// let idx = sel.recv(&rx);
    /// let oper = sel.select();
    /// assert_eq!(oper.index(), idx);
    /// assert_eq!(oper.recv(&rx).unwrap(), 1);
    /// ```
    pub fn index(&self) -> usize {
        self.op_index
    }

    /// Completes a receive operation.
    ///
    /// ```rust
    /// use crossbeam_ring_channel::{ring_bounded, Select};
    ///
    /// let (tx, rx) = ring_bounded::<i32>(1);
    /// tx.send(3).unwrap();
    ///
    /// let mut sel = Select::new();
    /// let _ = sel.recv(&rx);
    /// let oper = sel.select();
    /// assert_eq!(oper.recv(&rx).unwrap(), 3);
    /// ```
    pub fn recv<T, R>(self, rx: &R) -> Result<T, RecvError>
    where
        R: SelectedRecv<T>,
    {
        R::recv(self, rx)
    }

    /// Completes a send operation.
    ///
    /// ```rust
    /// use crossbeam_channel::unbounded;
    /// use crossbeam_ring_channel::Select;
    ///
    /// let (tx, rx) = unbounded::<i32>();
    /// let mut sel = Select::new();
    /// let _ = sel.send(&tx);
    /// let oper = sel.select();
    /// oper.send(&tx, 4).unwrap();
    /// assert_eq!(rx.recv().unwrap(), 4);
    /// ```
    pub fn send<T, S>(self, tx: &S, msg: T) -> Result<(), SendError<T>>
    where
        S: SelectedSend<T>,
    {
        S::send(self, tx, msg)
    }
}

/// Trait implemented by receiver types that can be registered with `Select`.
///
/// ```rust
/// use crossbeam_ring_channel::{ring_bounded, Select, SelectRecv};
///
/// let (_tx, rx) = ring_bounded::<i32>(1);
/// let mut sel = Select::new();
/// let _ = SelectRecv::register(&mut sel, &rx);
/// ```
pub trait SelectRecv<'a, T> {
    /// Registers the receiver with the selector.
    ///
    /// ```rust
    /// use crossbeam_ring_channel::{ring_bounded, Select, SelectRecv};
    ///
    /// let (_tx, rx) = ring_bounded::<i32>(1);
    /// let mut sel = Select::new();
    /// let _ = SelectRecv::register(&mut sel, &rx);
    /// ```
    fn register(select: &mut Select<'a>, rx: &'a Self) -> usize;
}

/// Trait implemented by sender types that can be registered with `Select`.
///
/// ```rust
/// use crossbeam_channel::unbounded;
/// use crossbeam_ring_channel::{Select, SelectSend};
///
/// let (tx, _rx) = unbounded::<i32>();
/// let mut sel = Select::new();
/// let _ = SelectSend::register(&mut sel, &tx);
/// ```
pub trait SelectSend<'a, T> {
    /// Registers the sender with the selector.
    ///
    /// ```rust
    /// use crossbeam_channel::unbounded;
    /// use crossbeam_ring_channel::{Select, SelectSend};
    ///
    /// let (tx, _rx) = unbounded::<i32>();
    /// let mut sel = Select::new();
    /// let _ = SelectSend::register(&mut sel, &tx);
    /// ```
    fn register(select: &mut Select<'a>, tx: &'a Self) -> usize;
}

/// Trait implemented by receiver types that can complete a selected receive.
///
/// ```rust
/// use crossbeam_ring_channel::{ring_bounded, Select, SelectedRecv};
///
/// let (tx, rx) = ring_bounded::<i32>(1);
/// tx.send(8).unwrap();
///
/// let mut sel = Select::new();
/// let _ = sel.recv(&rx);
/// let oper = sel.select();
/// let msg = SelectedRecv::recv(oper, &rx).unwrap();
/// assert_eq!(msg, 8);
/// ```
pub trait SelectedRecv<T> {
    /// Completes a selected receive operation.
    ///
    /// # Panics
    ///
    /// When used with `RingReceiver`, this panics if the selector reports the
    /// receiver as ready but the ring buffer has no message while senders are
    /// still alive. This indicates a violation of the internal readiness
    /// signaling invariant.
    ///
    /// ```rust
    /// use crossbeam_ring_channel::{ring_bounded, Select, SelectedRecv};
    ///
    /// let (tx, rx) = ring_bounded::<i32>(1);
    /// tx.send(8).unwrap();
    ///
    /// let mut sel = Select::new();
    /// let _ = sel.recv(&rx);
    /// let oper = sel.select();
    /// let msg = SelectedRecv::recv(oper, &rx).unwrap();
    /// assert_eq!(msg, 8);
    /// ```
    fn recv(selected: SelectedOperation<'_>, rx: &Self) -> Result<T, RecvError>;
}

/// Trait implemented by sender types that can complete a selected send.
///
/// ```rust
/// use crossbeam_channel::unbounded;
/// use crossbeam_ring_channel::{Select, SelectedSend};
///
/// let (tx, rx) = unbounded::<i32>();
/// let mut sel = Select::new();
/// let _ = sel.send(&tx);
/// let oper = sel.select();
/// SelectedSend::send(oper, &tx, 6).unwrap();
/// assert_eq!(rx.recv().unwrap(), 6);
/// ```
pub trait SelectedSend<T> {
    /// Completes a selected send operation.
    ///
    /// ```rust
    /// use crossbeam_channel::unbounded;
    /// use crossbeam_ring_channel::{Select, SelectedSend};
    ///
    /// let (tx, rx) = unbounded::<i32>();
    /// let mut sel = Select::new();
    /// let _ = sel.send(&tx);
    /// let oper = sel.select();
    /// SelectedSend::send(oper, &tx, 6).unwrap();
    /// assert_eq!(rx.recv().unwrap(), 6);
    /// ```
    fn send(selected: SelectedOperation<'_>, tx: &Self, msg: T) -> Result<(), SendError<T>>;
}

/// Adapter used by `select!`/`select_biased!` to map ring receivers into
/// crossbeam-channel `recv` operations and then complete the receive.
///
/// This is intentionally hidden from public docs because it is a macro
/// implementation detail rather than a stable API surface.
#[doc(hidden)]
pub trait SelectRecvAdapter<T> {
    type Ready;

    fn ready_rx(&self) -> &Receiver<Self::Ready>;

    /// Completes a receive after a `select!` readiness notification.
    ///
    /// # Panics
    ///
    /// For `RingReceiver`, this panics if a readiness notification is observed
    /// but the ring buffer is empty while senders are still alive.
    fn complete_recv(&self, res: Result<Self::Ready, RecvError>) -> Result<T, RecvError>;
}

impl<T> SelectRecvAdapter<T> for RingReceiver<T> {
    type Ready = ();

    fn ready_rx(&self) -> &Receiver<Self::Ready> {
        self.ready_rx()
    }

    fn complete_recv(&self, res: Result<Self::Ready, RecvError>) -> Result<T, RecvError> {
        res?;
        match self.queue().pop() {
            Some(msg) => Ok(msg),
            None => {
                if !self.is_sender_alive() && self.is_empty() {
                    Err(RecvError)
                } else {
                    unreachable!("Spurious wakeup on select while senders are alive.")
                }
            }
        }
    }
}

impl<T> SelectRecvAdapter<T> for Receiver<T> {
    type Ready = T;

    fn ready_rx(&self) -> &Receiver<Self::Ready> {
        self
    }

    fn complete_recv(&self, res: Result<Self::Ready, RecvError>) -> Result<T, RecvError> {
        res
    }
}

impl<'a, T> SelectRecv<'a, T> for RingReceiver<T> {
    fn register(select: &mut Select<'a>, rx: &'a Self) -> usize {
        let inner_index = select.inner.recv(rx.ready_rx());
        select.ops.insert(
            inner_index,
            Op {
                kind: OpKind::RingRecv,
                handle: HandleId::of(rx),
            },
        );
        inner_index
    }
}

impl<'a, T> SelectRecv<'a, T> for Receiver<T> {
    fn register(select: &mut Select<'a>, rx: &'a Self) -> usize {
        let inner_index = select.inner.recv(rx);
        select.ops.insert(
            inner_index,
            Op {
                kind: OpKind::CrossbeamRecv,
                handle: HandleId::of(rx),
            },
        );
        inner_index
    }
}

impl<'a, T> SelectSend<'a, T> for Sender<T> {
    fn register(select: &mut Select<'a>, tx: &'a Self) -> usize {
        let inner_index = select.inner.send(tx);
        select.ops.insert(
            inner_index,
            Op {
                kind: OpKind::CrossbeamSend,
                handle: HandleId::of(tx),
            },
        );
        inner_index
    }
}

impl<T> SelectedRecv<T> for RingReceiver<T> {
    fn recv(selected: SelectedOperation<'_>, rx: &Self) -> Result<T, RecvError> {
        let SelectedOperation {
            select,
            inner,
            op_index,
        } = selected;
        let op = select
            .ops
            .get(&op_index)
            .expect("no operation with this index");
        match op.kind {
            OpKind::RingRecv => {
                let expected = op.handle;
                let actual = HandleId::of(rx);
                assert_eq!(expected, actual, "operation receiver mismatch");
                let _ = inner.recv(rx.ready_rx());
                match rx.queue().pop() {
                    Some(msg) => Ok(msg),
                    None => {
                        if !rx.is_sender_alive() && rx.is_empty() {
                            Err(RecvError)
                        } else {
                            unreachable!("Spurious wakeup on select while senders are alive.")
                        }
                    }
                }
            }
            _ => panic!("selected operation is not a ring recv"),
        }
    }
}

impl<T> SelectedRecv<T> for Receiver<T> {
    fn recv(selected: SelectedOperation<'_>, rx: &Self) -> Result<T, RecvError> {
        let SelectedOperation {
            select,
            inner,
            op_index,
        } = selected;
        let op = select
            .ops
            .get(&op_index)
            .expect("no operation with this index");
        match op.kind {
            OpKind::CrossbeamRecv => {
                let expected = op.handle;
                let actual = HandleId::of(rx);
                assert_eq!(expected, actual, "operation receiver mismatch");
                inner.recv(rx)
            }
            _ => panic!("selected operation is not a crossbeam-channel recv"),
        }
    }
}

impl<T> SelectedSend<T> for Sender<T> {
    fn send(selected: SelectedOperation<'_>, tx: &Self, msg: T) -> Result<(), SendError<T>> {
        let SelectedOperation {
            select,
            inner,
            op_index,
        } = selected;
        let op = select
            .ops
            .get(&op_index)
            .expect("no operation with this index");
        match op.kind {
            OpKind::CrossbeamSend => {
                let expected = op.handle;
                let actual = HandleId::of(tx);
                assert_eq!(expected, actual, "operation sender mismatch");
                inner.send(tx, msg)
            }
            _ => panic!("selected operation is not a crossbeam-channel send"),
        }
    }
}

/// Selects over ring receivers and crossbeam-channel send/recv operations.
///
/// ```rust
/// use crossbeam_ring_channel::{ring_bounded, select};
///
/// let (tx, rx) = ring_bounded::<i32>(1);
/// tx.send(42).unwrap();
///
/// select! {
///     recv(rx) -> msg => {
///         assert_eq!(msg.unwrap(), 42);
///     },
/// }
/// ```
#[macro_export]
macro_rules! select {
    ($($tokens:tt)*) => {
        $crate::select_internal!(select, $($tokens)*)
    };
}

/// Selects like `select!`, but prefers earlier arms when multiple are ready.
///
/// ```rust
/// use crossbeam_ring_channel::select_biased;
/// use crossbeam_channel::unbounded;
///
/// let (s1, r1) = unbounded::<i32>();
/// let (s2, r2) = unbounded::<i32>();
///
/// s1.send(10).unwrap();
/// s2.send(20).unwrap();
///
/// let chosen = select_biased! {
///     recv(r1) -> msg => {
///         msg.unwrap()
///     },
///     recv(r2) -> msg => {
///         msg.unwrap()
///     },
/// };
///
/// assert_eq!(chosen, 10);
/// ```
#[macro_export]
macro_rules! select_biased {
    ($($tokens:tt)*) => {
        $crate::select_internal!(select_biased, $($tokens)*)
    };
}

/// Internal macro used by `select!` and `select_biased!`.
///
/// ```rust
/// use crossbeam_ring_channel::{ring_bounded, select_internal};
///
/// let (tx, rx) = ring_bounded::<i32>(1);
/// tx.send(7).unwrap();
///
/// let value = select_internal!(select,
///     recv(rx) -> msg => { msg.unwrap() },
/// );
///
/// assert_eq!(value, 7);
/// ```
#[macro_export]
macro_rules! select_internal {
    ($which:ident, $($arms:tt)*) => {{
        $crate::__select_rewrite!($which, (), $($arms)*)
    }};
}

#[macro_export]
#[doc(hidden)]
macro_rules! __select_dispatch {
    (select, $($out:tt)*) => {{
        crossbeam_channel::select! { $($out)* }
    }};
    (select_biased, $($out:tt)*) => {{
        crossbeam_channel::select_biased! { $($out)* }
    }};
}

#[macro_export]
#[doc(hidden)]
macro_rules! __select_rewrite {
    ($which:ident, ($($out:tt)*),) => {{
        $crate::__select_dispatch!($which, $($out)*)
    }};
    ($which:ident, ($($out:tt)*), recv($rx:expr) -> $var:pat => $body:expr $(, $($rest:tt)*)? ) => {{
        $crate::__select_rewrite!(
            $which,
            (
                $($out)*
                recv($crate::SelectRecvAdapter::ready_rx(&$rx)) -> __ring_res => {
                    let $var = $crate::SelectRecvAdapter::complete_recv(&$rx, __ring_res);
                    $body
                },
            ),
            $($($rest)*)?
        )
    }};
    ($which:ident, ($($out:tt)*), $tok:tt $($rest:tt)*) => {{
        $crate::__select_rewrite!($which, ($($out)* $tok), $($rest)*)
    }};
}
