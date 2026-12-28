# Events without a key are held alone

An event without a key belongs to no customer, so it has no order to protect. Each one gets its own hold and never makes another event wait. Treating "no key" as one shared key would let a single failure hold every keyless event.
