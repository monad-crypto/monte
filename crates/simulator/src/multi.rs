use crate::{
    OrderBookExchangeSimulator, OrderBookExchangeSimulatorConfig, SimulatedFillLogRecord,
    SimulatedOrderLogRecord,
};
use algo_mm_core::{InstrumentId, Timestamp};
use algo_mm_engine::MarketDataPacket;
use algo_mm_execution::{
    CancelOrderRequest, ExecutionError, ExecutionVenue, OrderEvent, ReplaceOrderRequest,
    SubmitOrderRequest,
};
use std::collections::BTreeMap;

pub struct MultiInstrumentOrderBookExchangeSimulator {
    simulators: BTreeMap<InstrumentId, OrderBookExchangeSimulator>,
}

impl MultiInstrumentOrderBookExchangeSimulator {
    pub fn new(
        configs: impl IntoIterator<Item = (InstrumentId, OrderBookExchangeSimulatorConfig)>,
    ) -> Result<Self, ExecutionError> {
        let mut simulators = BTreeMap::new();
        for (instrument, config) in configs {
            config.validate().map_err(|error| {
                ExecutionError::new(format!(
                    "invalid simulator config for instrument {instrument}: {error}"
                ))
            })?;
            if simulators
                .insert(
                    instrument.clone(),
                    OrderBookExchangeSimulator::new(instrument.clone(), config),
                )
                .is_some()
            {
                return Err(ExecutionError::new(format!(
                    "duplicate simulator instrument {instrument}"
                )));
            }
        }
        if simulators.is_empty() {
            return Err(ExecutionError::new(
                "multi-instrument simulator requires at least one instrument",
            ));
        }
        Ok(Self { simulators })
    }

    pub fn advance_to(&mut self, timestamp: Timestamp) {
        for simulator in self.simulators.values_mut() {
            simulator.advance_to(timestamp);
        }
    }

    pub fn fill_lookahead_ns(&self) -> Timestamp {
        self.simulators
            .values()
            .map(|simulator| simulator.config().fill_lookahead_ns())
            .max()
            .unwrap_or(0)
    }

    pub fn advance_lookahead_group_to(&mut self, lookahead_ns: Timestamp, timestamp: Timestamp) {
        for simulator in self.simulators.values_mut() {
            if simulator.config().fill_lookahead_ns() == lookahead_ns {
                simulator.advance_to(timestamp);
            }
        }
    }

    pub fn on_market_data_packet(&mut self, packet: &MarketDataPacket) {
        for update in packet.updates() {
            for simulator in self.simulators.values_mut() {
                simulator.on_market_data_update(update);
            }
        }
    }

    pub fn on_market_data_packet_for_lookahead_group(
        &mut self,
        lookahead_ns: Timestamp,
        packet: &MarketDataPacket,
    ) {
        for update in packet.updates() {
            for simulator in self.simulators.values_mut() {
                if simulator.config().fill_lookahead_ns() == lookahead_ns {
                    simulator.on_market_data_update(update);
                }
            }
        }
    }

    pub fn order_log(&self) -> Vec<&SimulatedOrderLogRecord> {
        self.simulators
            .values()
            .flat_map(OrderBookExchangeSimulator::order_log)
            .collect()
    }

    pub fn fill_log(&self) -> Vec<&SimulatedFillLogRecord> {
        self.simulators
            .values()
            .flat_map(OrderBookExchangeSimulator::fill_log)
            .collect()
    }

    pub fn set_log_retention(&mut self, retain_logs: bool) {
        for simulator in self.simulators.values_mut() {
            simulator.set_log_retention(retain_logs);
        }
    }

    pub fn submitted_order_count(&self) -> usize {
        self.simulators
            .values()
            .map(OrderBookExchangeSimulator::submitted_order_count)
            .sum()
    }

    pub fn fill_count(&self) -> usize {
        self.simulators
            .values()
            .map(OrderBookExchangeSimulator::fill_count)
            .sum()
    }

    pub fn poll_until(&mut self, timestamp: Timestamp) -> Vec<OrderEvent> {
        let mut events = self
            .simulators
            .values_mut()
            .flat_map(|simulator| simulator.poll_events_until(timestamp))
            .collect::<Vec<_>>();
        events.sort_by_key(OrderEvent::timestamp);
        events
    }

    fn simulator_for_mut(
        &mut self,
        instrument: &InstrumentId,
    ) -> Result<&mut OrderBookExchangeSimulator, ExecutionError> {
        self.simulators.get_mut(instrument).ok_or_else(|| {
            ExecutionError::new(format!(
                "no simulator configured for instrument {instrument}"
            ))
        })
    }
}

impl ExecutionVenue for MultiInstrumentOrderBookExchangeSimulator {
    fn submit(&mut self, request: SubmitOrderRequest) -> Result<(), ExecutionError> {
        self.simulator_for_mut(&request.instrument)?.submit(request)
    }

    fn replace(&mut self, request: ReplaceOrderRequest) -> Result<(), ExecutionError> {
        self.simulator_for_mut(&request.submit.instrument)?
            .replace(request)
    }

    fn cancel(&mut self, request: CancelOrderRequest) -> Result<(), ExecutionError> {
        self.simulator_for_mut(&request.instrument)?.cancel(request)
    }

    fn poll(&mut self) -> Vec<OrderEvent> {
        let mut events = self
            .simulators
            .values_mut()
            .flat_map(|simulator| simulator.poll())
            .collect::<Vec<_>>();
        events.sort_by_key(OrderEvent::timestamp);
        events
    }
}
