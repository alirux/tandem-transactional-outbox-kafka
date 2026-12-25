package com.codingful.tandem.jdbc;

import static org.assertj.core.api.Assertions.assertThat;

import com.codingful.tandem.jdbc.JdbcOutboxStore.Waiting;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

/** Which of the rows put off a worker still remembers, and so can wake (LLD-jdbc §3.6). */
class RowsPutOffTest {

    private static final String DOWN = "down";
    private static final String COMES_AND_GOES = "comes-and-goes";
    private static final long DATABASE_TIME = 1_000_000_000L;

    private final AtomicLong nanos = new AtomicLong(-5);
    private final RowsPutOff rows = new RowsPutOff(4, nanos::get);

    private static Waiting dueIn(long id, long micros) {
        return new Waiting(id, DATABASE_TIME + micros);
    }

    private List<Long> remembered(String destination) {
        return rows.destinations().stream().filter(d -> d.name.equals(destination))
                .flatMap(d -> d.dueSoonest(100).stream()).map(Waiting::id).toList();
    }

    @Test
    void GIVEN_rows_put_off_in_any_order_WHEN_they_are_taken_to_be_woken_THEN_those_due_soonest_come_first_and_the_rest_stay() {
        rows.databaseTimeIs(DATABASE_TIME);
        rows.remember(DOWN, dueIn(1, 300));
        rows.remember(DOWN, dueIn(3, 100));
        rows.remember(DOWN, dueIn(2, 100));
        RowsPutOff.Destination down = rows.destinations().iterator().next();

        List<Waiting> chunk = down.dueSoonest(2);
        assertThat(chunk).extracting(Waiting::id).containsExactly(2L, 3L);
        assertThat(rows.size()).as("Not forgotten until they were woken").isEqualTo(3);

        rows.woken(down, chunk);
        assertThat(remembered(DOWN)).containsExactly(1L);
        rows.woken(down, down.dueSoonest(2));
        assertThat(rows.destinations()).isEmpty();
        assertThat(rows.size()).isZero();
    }

    @Test
    void GIVEN_two_destinations_that_are_back_WHEN_some_rows_of_the_first_were_woken_THEN_the_other_has_its_turn() {
        rows.databaseTimeIs(DATABASE_TIME);
        rows.remember(DOWN, dueIn(1, 100));
        rows.remember(DOWN, dueIn(2, 200));
        rows.remember(COMES_AND_GOES, dueIn(3, 300));
        RowsPutOff.Destination first = rows.destinations().iterator().next();

        rows.woken(first, first.dueSoonest(1));

        assertThat(rows.destinations()).extracting(d -> d.name).containsExactly(COMES_AND_GOES, DOWN);
    }

    @Test
    void GIVEN_rows_put_off_WHEN_time_passes_and_nothing_more_is_put_off_THEN_each_is_forgotten_once_it_is_due() {
        rows.databaseTimeIs(DATABASE_TIME);
        rows.remember(DOWN, dueIn(1, 1_000));
        rows.remember(DOWN, dueIn(2, 2_000));
        rows.remember(COMES_AND_GOES, dueIn(3, 1_000));

        nanos.addAndGet(Duration.ofNanos(999_999).toNanos());
        rows.forgetDue();
        assertThat(rows.size()).isEqualTo(3);

        nanos.addAndGet(1);
        rows.forgetDue();
        assertThat(remembered(DOWN)).containsExactly(2L);
        assertThat(rows.destinations()).hasSize(1);
        assertThat(rows.size()).isEqualTo(1);
    }

    @Test
    void GIVEN_rows_put_off_WHEN_the_database_tells_a_later_time_THEN_those_due_by_then_are_forgotten() {
        rows.databaseTimeIs(DATABASE_TIME);
        rows.remember(DOWN, dueIn(1, 1_000));
        rows.remember(DOWN, dueIn(2, 2_000));

        rows.databaseTimeIs(DATABASE_TIME + 1_000);

        assertThat(remembered(DOWN)).containsExactly(2L);
    }

    @Test
    void GIVEN_no_room_left_WHEN_another_row_is_put_off_THEN_the_destination_with_the_most_rows_gives_up_the_one_due_soonest() {
        rows.databaseTimeIs(DATABASE_TIME);
        rows.remember(COMES_AND_GOES, dueIn(1, 10));
        rows.remember(DOWN, dueIn(2, 300));
        rows.remember(DOWN, dueIn(3, 200));
        rows.remember(DOWN, dueIn(4, 400));

        rows.remember(COMES_AND_GOES, dueIn(5, 50));
        assertThat(remembered(COMES_AND_GOES)).containsExactly(1L, 5L);
        assertThat(remembered(DOWN)).containsExactly(2L, 4L);

        rows.remember("another", dueIn(6, 60));
        rows.remember("one-more", dueIn(7, 70));
        assertThat(rows.size()).isEqualTo(4);
        assertThat(remembered("one-more")).containsExactly(7L);
    }

    @Test
    void GIVEN_room_for_a_single_row_WHEN_another_destination_stops_THEN_the_first_is_forgotten_altogether() {
        RowsPutOff one = new RowsPutOff(1, nanos::get);
        one.databaseTimeIs(DATABASE_TIME);
        one.remember(DOWN, dueIn(1, 100));

        one.remember(COMES_AND_GOES, dueIn(2, 50));

        assertThat(one.destinations()).extracting(d -> d.name).containsExactly(COMES_AND_GOES);
        assertThat(one.size()).isEqualTo(1);
    }
}
