use super::{ClOrdId, OrdId, OrderEvent, OrderRequest, Px, Qty};
use std::{collections::HashMap, time::Duration};
use tokio::{sync::mpsc, time::interval};

pub struct Exchange {
    requests: mpsc::Receiver<OrderRequest>,
    events: mpsc::Sender<OrderEvent>,
}

impl Exchange {
    pub fn new(requests: mpsc::Receiver<OrderRequest>, events: mpsc::Sender<OrderEvent>) -> Self {
        Self { requests, events }
    }

    pub async fn run_simulation(&mut self) {
        let mut active_orders: HashMap<OrdId, (ClOrdId, Qty, Px)> = HashMap::new();
        let mut last_order_id = 0;
        let mut last_event_id = 0;
        let mut ticks = interval(Duration::from_secs(10));
        loop {
            let event_id = last_event_id + 1;
            let request = tokio::select! {
                _ = self.events.closed() => break,
                request = self.requests.recv() => {
                    let Some(request) = request else { break };
                    request
                }
                _ = ticks.tick() => {
                    for (order_id, (client_order_id, fill_quantity, price)) in active_orders.iter_mut() {
                        let fill = OrderEvent::OrderExecuted {
                            event_id, client_order_id: client_order_id.clone(), order_id: *order_id, fill_quantity: *fill_quantity, remaining_quantity: 0, price: *price,
                        };
                        last_event_id = event_id;
                        if self.events.send(fill).await.is_err() { break }
                    }
                    continue;
                }
            };

            last_event_id = event_id;
            let event = match request {
                OrderRequest::NewOrder {
                    client_order_id,
                    quantity: 0,
                    ..
                } => OrderEvent::OrderRequestRejected {
                    event_id,
                    client_order_id,
                    order_id: None,
                    reason: "quantity 0".into(),
                },
                OrderRequest::NewOrder {
                    client_order_id,
                    quantity,
                    limit_price,
                    ..
                } => {
                    last_order_id += 1;
                    let order_id = last_order_id;
                    let accepted = OrderEvent::OrderAccepted {
                        event_id,
                        client_order_id: client_order_id.clone(),
                        order_id,
                    };
                    if self.events.send(accepted).await.is_err() {
                        break;
                    }
                    if let Some(price) = limit_price {
                        active_orders.insert(order_id, (client_order_id, quantity, price));
                        continue;
                    }
                    last_event_id += 1;
                    OrderEvent::OrderExecuted {
                        event_id: last_event_id,
                        client_order_id,
                        order_id,
                        fill_quantity: quantity,
                        remaining_quantity: 0,
                        price: 100.0,
                    }
                }
                OrderRequest::OrderAmend {
                    client_order_id,
                    order_id,
                    ..
                }
                | OrderRequest::OrderCancel {
                    client_order_id,
                    order_id,
                } if !active_orders.contains_key(&order_id) => OrderEvent::OrderRequestRejected {
                    event_id,
                    client_order_id,
                    order_id: Some(order_id),
                    reason: "unknown order".into(),
                },
                OrderRequest::OrderAmend {
                    client_order_id: _,
                    order_id,
                    quantity,
                    limit_price,
                } => {
                    let (client_order_id, old_qty, old_price) =
                        active_orders.remove(&order_id).unwrap();
                    let new_requested_quantity = quantity.unwrap_or(old_qty);
                    let price = limit_price.unwrap_or(old_price);
                    last_order_id += 1;
                    let new_order_id = last_order_id;
                    active_orders.insert(
                        new_order_id,
                        (client_order_id.clone(), new_requested_quantity, price),
                    );
                    OrderEvent::OrderAmended {
                        event_id,
                        client_order_id,
                        order_id,
                        new_order_id,
                        new_requested_quantity,
                        new_limit_price: Some(price),
                    }
                }
                OrderRequest::OrderCancel {
                    client_order_id: _,
                    order_id,
                } => {
                    let (client_order_id, _, _) = active_orders.remove(&order_id).unwrap();
                    OrderEvent::OrderCanceled {
                        event_id,
                        client_order_id,
                        order_id,
                    }
                }
            };
            if self.events.send(event).await.is_err() {
                break;
            }
        }
    }
}
