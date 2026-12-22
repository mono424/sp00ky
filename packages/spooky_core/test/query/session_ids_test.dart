import 'package:spooky_core/src/query/session_ids.dart';
import 'package:spooky_core/src/query/sql.dart';
import 'package:test/test.dart';

void main() {
  test('names every socket once, and says when one is missing', () {
    final ids = SessionIds()..opened();
    // The one open needs no id: the server knows who asks.
    expect(ids.list, isEmpty);
    ids
      ..learned('a')
      ..learned('a')
      ..opened();
    expect(ids.list, ['a']);
    // It closed without a word.
    ids
      ..opened()
      ..learned('c');
    expect(ids.list, [unknownSocket, 'a', 'c']);
  });

  test('says so when there were too many', () {
    final ids = SessionIds();
    for (var i = 0; i <= maxSessionIds; i++) {
      expect(ids.list, isNot(contains(unknownSocket)));
      ids
        ..opened()
        ..learned('s$i');
    }
    expect(ids.list, hasLength(maxSessionIds + 1));
    expect(ids.list.take(2), [unknownSocket, 's1']);
  });

  test('a user table is heard unfiltered then, the anon table never', () {
    const sids = [unknownSocket, 's1'];
    final own = listRefLive('_00_list_ref_user_x',
        inlineBodies: true, sessionIds: sids);
    expect(own.sql, 'LIVE SELECT * FROM _00_list_ref_user_x FETCH out');
    expect(own.vars, isEmpty);
    final anon =
        listRefLive('_00_list_ref_anon', inlineBodies: false, sessionIds: sids);
    expect(anon.vars, {'sids': sids});
  });
}
