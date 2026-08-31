package dev.kafkavisibly;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;

class RuleTest {

    @Test
    void rule110TruthTable() {
        // Rule 110, neighbourhoods 111,110,101,100,011,010,001,000 -> 0,1,1,0,1,1,1,0
        int[][] cases = {
            {1,1,1, 0}, {1,1,0, 1}, {1,0,1, 1}, {1,0,0, 0},
            {0,1,1, 1}, {0,1,0, 1}, {0,0,1, 1}, {0,0,0, 0},
        };
        for (int[] c : cases) {
            assertEquals(c[3], Rule.next(110, c[0], c[1], c[2]),
                "110(" + c[0] + c[1] + c[2] + ")");
        }
    }

    @Test
    void rule90IsXorOfNeighbours() {
        for (int l = 0; l <= 1; l++)
            for (int c = 0; c <= 1; c++)
                for (int r = 0; r <= 1; r++)
                    assertEquals(l ^ r, Rule.next(90, l, c, r));
    }
}
