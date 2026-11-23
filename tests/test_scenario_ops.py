"""What a scenario asks and sends (core/scenario_ops) and how an answer is read (adapters/observe): shared by both runners."""
import unittest

from p18.adapters.observe import question_wire, read_answer
from p18.core import ops
from p18.core.codec import CLASS_IN, TYPE_A, TYPE_SOA, TYPE_TXT, Header, Message, Question, ROOT, Raw, ResourceRecord, SOA, decode_message, encode_message
from p18.core.resolver import TYPE_ANY
from p18.core.scenario_ops import create_zone_op, is_pair_turn, load_request, name_of, questions, setup_zone, write_op

LOAD = {"writes_per_s": 2, "queries_per_s": 10, "names": ["www.example.test.", "a.example.test."], "pairs": True}


class OpsTest(unittest.TestCase):
    def test_a_zone_request_has_a_valid_id_and_zone(self):
        op, op_id = create_zone_op({"zone": "example.test."})
        self.assertEqual(op_id, "setup-example-test")
        self.assertEqual(op.kind, "create_zone")

    def test_a_write_takes_its_id_from_the_action_or_the_counter(self):
        action = {"zone": "example.test.", "name": "www.example.test.", "value": "192.0.2.1"}
        self.assertEqual(write_op(action, 7)[1], "write-7")
        self.assertEqual(write_op({**action, "id": "mine"}, 7)[1], "mine")

    def test_a_write_can_be_an_a_a_cname_or_a_txt(self):
        base = {"zone": "example.test.", "name": "x.example.test."}
        for extra in ({"value": "192.0.2.1"}, {"type": "CNAME", "value": "www.example.test."}, {"type": "TXT", "value": "hello"}):
            with self.subTest(extra):
                op, _ = write_op({**base, **extra}, 1)
                self.assertEqual(op.kind, "put_rrset")

    def test_every_second_request_of_a_load_with_pairs_is_a_batch(self):
        kinds = [(load_request(LOAD, "example.test.", k)[1].split("-")[0], is_pair_turn(LOAD, k)) for k in range(1, 7)]
        self.assertEqual(kinds, [("pair", True), ("load", False)] * 3)
        self.assertEqual(load_request(LOAD, "example.test.", 1)[0].kind, "batch")
        self.assertEqual(load_request({**LOAD, "pairs": False}, "example.test.", 1)[1], "load-1")

    def test_the_two_halves_of_a_pair_carry_the_same_counter(self):
        op, _ = load_request(LOAD, "example.test.", 251)
        a, txt = op.items
        self.assertEqual((a.rdata[0].address[2] * 250 + a.rdata[0].address[3], txt.rdata[0].strings[0]), (251, b"251"))

    def test_the_questions_of_a_tick(self):
        self.assertEqual(questions(LOAD, "example.test.", 0), [("example.test.", TYPE_SOA), ("pair.example.test.", TYPE_ANY)])
        self.assertEqual(questions(LOAD, "example.test.", 1), [("a.example.test.", TYPE_A), ("pair.example.test.", TYPE_ANY)])
        self.assertEqual(questions({**LOAD, "pairs": False}, "example.test.", 2), [("www.example.test.", TYPE_A)])

    def test_names_to_watch_are_asked_about_every_tick_and_soa_only_asks_for_the_soa(self):
        load = {"writes_per_s": 0, "queries_per_s": 10, "names": ["www.example.test."], "watch": ["www.other.test."]}
        self.assertEqual(questions(load, "example.test.", 1), [("www.example.test.", TYPE_A), ("www.other.test.", TYPE_A)])
        soa = {**load, "soa_only": True}
        self.assertEqual([q for k in (1, 2, 3) for q in questions(soa, "example.test.", k) if q[1] == TYPE_SOA], [("example.test.", TYPE_SOA)] * 3)

    def test_the_zone_of_a_load(self):
        self.assertEqual(setup_zone({"zone": "other.test."}, []), "other.test.")
        self.assertEqual(setup_zone(None, [{"do": "create_zone", "zone": "z.test."}]), "z.test.")
        self.assertEqual(setup_zone(None, []), "example.test.")

    def test_every_request_of_the_load_is_a_valid_operation(self):
        for k in range(1, 60):
            op, op_id = load_request(LOAD, "example.test.", k)
            decoded, error = ops.decode(ops.encode(op))
            self.assertIsNone(error)
            self.assertEqual(decoded, op, op_id)


class AnswerTest(unittest.TestCase):
    def test_a_question_has_an_opt_record_unless_told_not_to(self):
        with_opt, _ = decode_message(question_wire("www.example.test.", TYPE_A))
        without, _ = decode_message(question_wire("www.example.test.", TYPE_A, edns=False))
        self.assertEqual((len(with_opt.additional), len(without.additional)), (1, 0))

    def test_an_answer_is_read_for_code_authority_extended_error_and_serial(self):
        soa = SOA(name_of("ns1.example.test."), name_of("h.example.test."), 42, 1, 1, 1, 1)
        edns = ResourceRecord(ROOT, 41, 1232, 0, Raw((15).to_bytes(2, "big") + (2).to_bytes(2, "big") + (24).to_bytes(2, "big")))
        wire, _ = encode_message(Message(Header(id=1, qr=True, aa=True, rcode=2), (Question(name_of("example.test."), TYPE_SOA, CLASS_IN),),
                                         (ResourceRecord(name_of("example.test."), TYPE_SOA, CLASS_IN, 60, soa),), (), (edns,)))
        seen = read_answer(wire)
        self.assertEqual((seen["rcode"], seen["aa"], seen["ede"], seen["serial"]), (2, True, 24, 42))

    def test_an_answer_without_an_extended_error_or_serial(self):
        wire, _ = encode_message(Message(Header(id=1, qr=True, rcode=3), (Question(name_of("x.example.test."), TYPE_TXT, CLASS_IN),)))
        seen = read_answer(wire)
        self.assertEqual((seen["rcode"], seen["aa"], seen["ede"], seen["serial"], seen["answers"]), (3, False, None, None, ()))


if __name__ == "__main__":
    unittest.main()
