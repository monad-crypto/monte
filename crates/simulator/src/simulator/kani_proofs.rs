use super::LevelKey;
use monte_core::Side;

#[kani::proof]
fn level_key_roundtrip_and_strict_order_for_finite_prices() {
    let is_buy: bool = kani::any();
    let side = if is_buy { Side::Buy } else { Side::Sell };
    let p1: f64 = kani::any();
    let p2: f64 = kani::any();
    kani::assume(p1.is_finite() && p2.is_finite());
    // Exclude negative zero which has a distinct bit pattern from +0.0.
    kani::assume(!(p1 == 0.0 && p1.is_sign_negative()));
    kani::assume(!(p2 == 0.0 && p2.is_sign_negative()));

    let k1 = LevelKey::new(side, p1);
    let k2 = LevelKey::new(side, p2);
    assert_eq!(k1.side(), side);
    assert_eq!(k1.price(), p1);
    assert_eq!(k2.side(), side);
    assert_eq!(k2.price(), p2);
    if p1 < p2 {
        assert!(k1 < k2);
    } else if p1 > p2 {
        assert!(k1 > k2);
    } else {
        assert_eq!(k1, k2);
    }
}
