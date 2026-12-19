---------------------------- MODULE MCAllocation ----------------------------
EXTENDS Allocation

MCCap == [h \in Hosts |-> 1]
MCCapShrink == [h \in Hosts |-> 2]
InstSym == Permutations(Insts)
\* Faults stop eventually: the bound itself guarantees it.
=============================================================================
