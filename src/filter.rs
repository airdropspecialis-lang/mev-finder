use yellowstone_grpc_proto::geyser::SubscribeUpdateTransaction;
use yellowstone_grpc_proto::solana::storage::confirmed_block::CompiledInstruction;

/// =======================
/// Program IDs (RAW BYTES)
/// =======================

// Raydium AMM v4
pub const RAYDIUM_AMM_V4: [u8; 32] = [
    103, 53, 107, 80, 88, 57, 77, 72, 84, 106, 83, 50, 122, 116, 49, 113,
    102, 114, 49, 78, 89, 72, 117, 72, 100, 105, 88, 69, 83, 76, 105, 71,
];

// Pump.fun (OFFICIAL)
pub const PUMPFUN_PROGRAM: [u8; 32] = [
    81, 13, 230, 114, 218, 145, 141, 107, 230, 245, 235, 12, 11, 40, 151, 151,
    217, 103, 14, 187, 156, 120, 194, 192, 166, 17, 212, 197, 240, 48, 196, 44,
];

// SPL Token Program (Tokenkeg...)
pub const SPL_TOKEN_PROGRAM: [u8; 32] = [
    6, 161, 35, 201, 22, 114, 115, 235, 12, 124, 150, 11, 211, 210, 102, 10,
    26, 187, 123, 45, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
];

/// Burn destinations
const BURN_DESTINATIONS: [[u8; 32]; 2] = [
    [0u8; 32], // System / 1111...
    [ // Incinerator
        6, 161, 35, 201, 22, 114, 115, 235,
        12, 124, 150, 11, 211, 210, 102, 10,
        26, 187, 123, 45, 1, 0, 0, 0,
        0, 0, 0, 0, 0, 0, 0, 0,
    ],
];

#[repr(u8)]
#[derive(Debug, Clone, Copy)]
pub enum TargetDex {
    Raydium = 1,
    PumpFun = 2,
}

/// =======================
/// PROOF ENGINE
/// =======================

pub fn verify_opportunity(tx: &SubscribeUpdateTransaction) -> Option<TargetDex> {
    let tx_inner = tx.transaction.as_ref()?;
    let meta = tx_inner.meta.as_ref()?;
    let msg = tx_inner.transaction.as_ref()?.message.as_ref()?;

    let account_keys: Vec<[u8; 32]> = msg.account_keys
        .iter()
        .map(|k| k.clone().try_into().unwrap_or([0u8; 32]))
        .collect();

    // Raydium init + atomic LP burn
    if is_raydium_init(&msg.instructions, &account_keys)
        && lp_burned_in_tx(meta, &account_keys)
    {
        return Some(TargetDex::Raydium);
    }

    // Pump.fun migration
    if is_pump_migration(&msg.instructions, &account_keys) {
        return Some(TargetDex::PumpFun);
    }

    None
}

/// =======================
/// RAYDIUM INIT (Initialize2)
/// =======================

fn is_raydium_init(ixs: &[CompiledInstruction], keys: &[[u8; 32]]) -> bool {
    ixs.iter().any(|ix| {
        keys.get(ix.program_id_index as usize) == Some(&RAYDIUM_AMM_V4)
            && ix.data.first() == Some(&1)
    })
}

/// =======================
/// PUMP.FUN MIGRATION
/// =======================

fn is_pump_migration(ixs: &[CompiledInstruction], keys: &[[u8; 32]]) -> bool {
    ixs.iter().any(|ix| {
        keys.get(ix.program_id_index as usize) == Some(&PUMPFUN_PROGRAM)
            && ix.data.starts_with(&[24, 48, 23, 197, 12, 115, 111, 232])
    })
}

/// =======================
/// LP BURN CHECK (INNER IX)
/// =======================

fn lp_burned_in_tx(
    meta: &yellowstone_grpc_proto::geyser::TransactionStatusMeta,
    keys: &[[u8; 32]],
) -> bool {
    let inner = match &meta.inner_instructions {
        Some(i) => i,
        None => return false,
    };

    for frame in inner {
        for ix in &frame.instructions {
            if keys.get(ix.program_id_index as usize) != Some(&SPL_TOKEN_PROGRAM) {
                continue;
            }

            let tag = match ix.data.first() {
                Some(t) => *t,
                None => continue,
            };

            let dst_idx = match tag {
                3 | 7 => ix.accounts.get(1),  // Transfer / MintTo
                12 => ix.accounts.get(2),     // TransferChecked
                _ => None,
            };

            if let Some(&i) = dst_idx {
                if let Some(dst) = keys.get(i as usize) {
                    if BURN_DESTINATIONS.iter().any(|b| b == dst) {
                        return true;
                    }
                }
            }
        }
    }

    false
}
