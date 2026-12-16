/-
# `NatsTransportLeanInTest`

The test library's root module. It carries the controlled loopback peers and
the driver-support fixtures the contract executables import:
`NatsTransportLeanInTest.ChannelPeers` and
`NatsTransportLeanInTest.ClientPeers` hold the channel and client peers,
`NatsTransportLeanInTest.JetStreamPeers` the JetStream peer,
`NatsTransportLeanInTest.MachineHandler` and
`NatsTransportLeanInTest.ServicePeers` the service fixtures,
`NatsTransportLeanInTest.ContractJetStream` and the two reconnect modules the
contract fixtures the drivers share, and `NatsTransportLeanInTest.SmokePeer`
with `NatsTransportLeanInTest.Smoke` the loopback smoke's peer and root.
-/
import NatsTransportLeanInTest.ChannelPeers
import NatsTransportLeanInTest.ClientPeers
import NatsTransportLeanInTest.JetStreamPeers
import NatsTransportLeanInTest.MachineHandler
import NatsTransportLeanInTest.ServicePeers
import NatsTransportLeanInTest.ContractJetStream
import NatsTransportLeanInTest.ContractReconnectReplay
import NatsTransportLeanInTest.ContractReconnectPolicies
import NatsTransportLeanInTest.Smoke
import NatsTransportLeanInTest.SmokePeer
import NatsTransportLeanInTest.ContractDispatch
